// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Conformance tests for the SplitColumnsBlock wire.

use std::convert::TryFrom;

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use cloud_encryption::EncryptionState;
use tidb_query_common::storage::{RequestedColumns, RowCell, RowValue};
use tidb_query_datatype::{
    codec::{
        data_type::ScalarValue,
        datum::Datum,
        row::v2::{
            RowSlice,
            encoder_for_test::{Column, RowEncoder},
        },
        table::{encode_row as encode_row_v1, encode_row_key},
    },
    expr::EvalContext,
};

use super::{
    BlockBuilder, BlockFormat, BlockV1Builder, BuilderImpl, SsTable,
    block_iterator::{BlockIterator, SplitColumnsBlockIterator, SstBlockIterator},
    cache_item::{CacheItem, DataBlockHandle},
    split_columns_block_builder::SplitColumnsBlockBuilder,
    split_columns_block_codec::{RowV2MaterializationBuffer, SplitColumnsBlockView},
    split_columns_encoding::{
        BLOB_REF_WIRE_LEN, BlockMode, COLUMN_HAS_AUX, COLUMN_INLINE_VALUE, COLUMN_RANK_ENTRY_LEN,
        COLUMN_VALUE_SHIFT, HAS_ROW_SUMMARIES_FLAG, HEADER_BLOB_REFS_OFFSET,
        HEADER_BLOCK_MODE_OFFSET, HEADER_BODY_LEN_OFFSET, HEADER_FLAGS_OFFSET,
        HEADER_KEY_END_WIDTH_OFFSET, HEADER_KEY_SUFFIXES_OFFSET, HEADER_MAGIC_OFFSET,
        HEADER_MODE_PARAMETER_OFFSET, HEADER_MODE_SECTION_1_OFFSET, HEADER_MODE_SECTION_2_OFFSET,
        HEADER_OLD_VERSIONS_OFFSET, HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET, HEADER_RAW_VALUES_OFFSET,
        HEADER_ROW_AREA_OFFSET, HEADER_ROW_COUNT_OFFSET, HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET,
        HEADER_ROW_VALUE_LEN_WIDTH_OFFSET, HEADER_USER_META_MODE_OFFSET, HEADER_USER_METAS_OFFSET,
        HEADER_VERSION_WIDTH_OFFSET, RANK_CHECKPOINT_STRIDE, ROW_RANK_ENTRY_LEN, RecordKind,
        RowV2ColumnValueEncoding, SPLIT_COLUMNS_BLOCK_MAGIC, USER_META_FIXED, USER_META_OFFSETS16,
    },
};
use crate::table::{
    BIT_BLOB_REF, BIT_DELETE, BIT_HAS_OLD_VERSION, ChecksumType, InnerKey, LZ4_COMPRESSION,
    NO_COMPRESSION, Value, ZSTD_COMPRESSION, blobtable::BlobRef, file::InMemFile,
};

fn encode_row(columns: Vec<Column>) -> Vec<u8> {
    let mut row = Vec::new();
    row.write_row(&mut EvalContext::default(), columns).unwrap();
    row
}

fn encoded_value(meta: u8, user_meta: &[u8], version: u64, value: &[u8]) -> Vec<u8> {
    if meta & BIT_BLOB_REF != 0 {
        assert_eq!(value.len(), BLOB_REF_WIRE_LEN);
        // `Value::encode_buf` deliberately rejects BlobRef metadata. Encode
        // the exact 20-byte wire payload first, then set the metadata byte.
        let mut output = Value::encode_buf(meta & !BIT_BLOB_REF, user_meta, version, value);
        output[0] = meta;
        return output;
    }
    Value::encode_buf(meta, user_meta, version, value)
}

fn legacy_padded_blob_value(user_meta: &[u8], version: u64, blob_ref: BlobRef) -> Vec<u8> {
    let mut payload = [0u8; 24];
    blob_ref.serialize(&mut payload[..BLOB_REF_WIRE_LEN]);
    let mut output = Value::encode_buf(0, user_meta, version, &payload);
    output[0] = BIT_BLOB_REF;
    output
}

fn encode_row_v1_value(column_id: i64, value: &[u8]) -> Vec<u8> {
    encode_row_v1(
        &mut EvalContext::default(),
        vec![Datum::Bytes(value.to_vec())],
        &[column_id],
    )
    .unwrap()
}

fn build_block(rows: &[(Vec<u8>, Vec<u8>)]) -> Vec<u8> {
    let mut builder = SplitColumnsBlockBuilder::new();
    for (key, value) in rows {
        builder.add_entry(key, Value::decode(value), None);
    }
    let mut block = Vec::new();
    builder.finish_into(&mut block).unwrap();
    block
}

fn build_block_with_implicit_columns(rows: &[(Vec<u8>, Vec<u8>)], column_ids: &[u32]) -> Vec<u8> {
    let mut builder = SplitColumnsBlockBuilder::new();
    builder.force_implicit_columns_for_test(column_ids);
    for (key, value) in rows {
        builder.add_entry(key, Value::decode(value), None);
    }
    builder
        .prepare_finish(NO_COMPRESSION, 0, usize::MAX)
        .unwrap();
    let mut block = Vec::new();
    builder.finish_into(&mut block).unwrap();
    block
}

fn open_block_iterator(body: Bytes) -> SplitColumnsBlockIterator {
    let block = DataBlockHandle::prepare(BlockFormat::SplitColumnsBlock, body).unwrap();
    SplitColumnsBlockIterator::attach(block, None).unwrap()
}

fn build_block_with_old_versions(rows: &[(Vec<u8>, Vec<u8>, u64)]) -> Vec<u8> {
    let mut builder = SplitColumnsBlockBuilder::new();
    for (key, value, old_version) in rows {
        builder.add_entry(key, Value::decode(value), None);
        if *old_version != 0 {
            builder.patch_last_old_version(*old_version);
        }
    }
    let mut block = Vec::new();
    builder.finish_into(&mut block).unwrap();
    block
}

fn build_split_sst_bytes(
    file_id: u64,
    block_size: usize,
    checksum_type: ChecksumType,
    rows: &[(Vec<u8>, Vec<u8>)],
) -> Vec<u8> {
    build_split_sst_bytes_with_compression(
        file_id,
        block_size,
        NO_COMPRESSION,
        0,
        checksum_type,
        rows,
    )
}

fn build_split_sst_bytes_with_compression(
    file_id: u64,
    block_size: usize,
    compression_type: u8,
    compression_level: i32,
    checksum_type: ChecksumType,
    rows: &[(Vec<u8>, Vec<u8>)],
) -> Vec<u8> {
    let mut builder = BuilderImpl::<SplitColumnsBlockBuilder>::new_with_block_builder(
        file_id,
        block_size,
        compression_type,
        compression_level,
        checksum_type,
        None,
    );
    for (key, value) in rows {
        builder
            .add_split_columns(InnerKey::from_inner_buf(key), &Value::decode(value), None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    bytes
}

fn open_in_memory_sst(file_id: u64, bytes: Vec<u8>) -> SsTable {
    let file = InMemFile::new(file_id, bytes.into());
    SsTable::new(
        std::sync::Arc::new(file),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn build_split_sst(file_id: u64, rows: &[(Vec<u8>, Vec<u8>)]) -> SsTable {
    SsTable::new(
        std::sync::Arc::new(InMemFile::new(
            file_id,
            build_split_sst_bytes(file_id, 64 * 1024, ChecksumType::Crc32c, rows).into(),
        )),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn build_sst<ConcreteBlockBuilder: BlockBuilder>(
    file_id: u64,
    rows: &[(Vec<u8>, Vec<u8>)],
) -> SsTable {
    let mut builder = BuilderImpl::<ConcreteBlockBuilder>::new_with_block_builder(
        file_id,
        64 * 1024,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );
    for (key, value) in rows {
        builder
            .add(InnerKey::from_inner_buf(key), &Value::decode(value), None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    SsTable::new(
        std::sync::Arc::new(InMemFile::new(file_id, bytes.into())),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn rewrite_tables<ConcreteBlockBuilder: BlockBuilder>(file_id: u64, inputs: &[SsTable]) -> SsTable {
    let input_iters = inputs
        .iter()
        .map(|table| -> Box<dyn crate::table::Iterator> { table.new_iterator(false, false) })
        .collect();
    let mut iter = crate::table::new_merge_iterator(input_iters, false);
    let mut builder = BuilderImpl::<ConcreteBlockBuilder>::new_with_block_builder(
        file_id,
        64 * 1024,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );
    iter.rewind().unwrap();
    while iter.valid() {
        let key = iter.key();
        let value = iter.value();
        builder.add(key, &value, None).unwrap();
        iter.next_all_version().unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    SsTable::new(
        std::sync::Arc::new(InMemFile::new(file_id, bytes.into())),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap()
}

fn collect_sst_rows(table: &SsTable) -> Vec<(Vec<u8>, u64, Vec<u8>)> {
    let mut rows = Vec::new();
    let mut iter = table.new_iterator(false, false);
    iter.rewind().unwrap();
    while iter.valid() {
        let key = iter.key().to_vec();
        let value = iter.value();
        rows.push((key, value.version, value.get_value().to_vec()));
        iter.next_all_version().unwrap();
    }
    rows
}

fn rows_with_constant_column(count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..count)
        .map(|index| {
            (
                encode_row_key(77, index as i64 + 1),
                encoded_value(
                    0,
                    &[],
                    index as u64 + 1,
                    &encode_row(vec![Column::new(
                        1,
                        ScalarValue::Bytes(Some(b"same".to_vec())),
                    )]),
                ),
            )
        })
        .collect()
}

fn mixed_column_value(row: usize, column_id: i64, length: usize) -> Vec<u8> {
    let mut state = ((row as u64) << 32) | column_id as u64;
    let mut bytes = Vec::with_capacity(length + 7);
    while bytes.len() < length {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut value = state;
        value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        bytes.extend_from_slice(&(value ^ (value >> 31)).to_le_bytes());
    }
    bytes.truncate(length);
    bytes
}

fn rows_with_repeated_and_random_columns(count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..count)
        .map(|row| {
            let mut columns = Vec::with_capacity(13);
            if row % 11 != 0 {
                let value = (row % 13 != 0).then(|| vec![b'R'; 96]);
                columns.push(Column::new(1, ScalarValue::Bytes(value)));
            }
            columns.push(Column::new(2, ScalarValue::Bytes(Some(b"yes".to_vec()))));
            columns.push(Column::new(
                3,
                ScalarValue::Bytes(Some(mixed_column_value(row, 3, 48))),
            ));

            let mut sparse_ids = (0..10)
                .map(|slot| 100 + ((row * 17 + slot * 97) % 1000) as i64)
                .collect::<Vec<_>>();
            sparse_ids.sort_unstable();
            for id in sparse_ids {
                columns.push(Column::new(
                    id,
                    ScalarValue::Bytes(Some(mixed_column_value(row, id, 8))),
                ));
            }

            let value = encode_row(columns);
            (
                encode_row_key(310, row as i64 + 1),
                encoded_value(0, &[], row as u64 + 1, &value),
            )
        })
        .collect()
}

fn rows_crossing_column_rank_boundaries(count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..count)
        .map(|row| {
            let mut columns = Vec::with_capacity(3);
            if row != 63 {
                let repeated = (row != 64).then(|| {
                    let variant = mixed_column_value(row, 1, 8)[0] % 16;
                    vec![b'a' + variant; 96]
                });
                columns.push(Column::new(1, ScalarValue::Bytes(repeated)));
            }
            columns.push(Column::new(
                2,
                ScalarValue::Bytes(Some(mixed_column_value(row, 2, 48))),
            ));
            let sparse_id = 100 + ((row * 97) % 1000) as i64;
            columns.push(Column::new(
                sparse_id,
                ScalarValue::Bytes(Some(mixed_column_value(row, sparse_id, 8))),
            ));
            let value = encode_row(columns);
            (
                encode_row_key(311, row as i64 + 1),
                encoded_value(0, &[], row as u64 + 1, &value),
            )
        })
        .collect()
}

fn rows_with_implicit_and_inline_columns() -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..130usize)
        .map(|row| {
            let mut columns = Vec::with_capacity(3);
            match row % 5 {
                0 | 3 => columns.push(Column::new(
                    2,
                    ScalarValue::Bytes(Some(vec![b'r', row as u8])),
                )),
                1 => columns.push(Column::new(2, ScalarValue::Bytes(None))),
                _ => {}
            }
            match row {
                63 | 127 => {}
                64 | 128 => columns.push(Column::new(5, ScalarValue::Bytes(None))),
                _ => columns.push(Column::new(
                    5,
                    ScalarValue::Bytes(Some(mixed_column_value(row, 5, 17 + row % 7))),
                )),
            }
            match row % 3 {
                0 => columns.push(Column::new(
                    1000,
                    ScalarValue::Bytes(Some(vec![row as u8; 7])),
                )),
                1 => columns.push(Column::new(1000, ScalarValue::Bytes(None))),
                _ => {}
            }
            let value = encode_row(columns);
            (
                encode_row_key(313, row as i64 + 1),
                encoded_value(
                    0,
                    if row.is_multiple_of(2) { b"m" } else { b"" },
                    row as u64 + 1,
                    &value,
                ),
            )
        })
        .collect()
}

fn hybrid_layout(block: &[u8]) -> (usize, usize) {
    assert_eq!(block[HEADER_BLOCK_MODE_OFFSET], BlockMode::Hybrid as u8);
    let parameter = LittleEndian::read_u32(&block[HEADER_MODE_PARAMETER_OFFSET..]);
    ((parameter >> 8) as usize, (parameter & 0xff) as usize)
}

fn assert_column_only_hybrid(block: &[u8]) {
    let (column_count, row_end_width) = hybrid_layout(block);
    assert!(column_count > 0);
    assert_eq!(row_end_width, 0);
}

fn assert_row_only_hybrid(block: &[u8], expected_row_end_width: usize) {
    let (column_count, row_end_width) = hybrid_layout(block);
    assert_eq!(column_count, 0);
    assert_eq!(row_end_width, expected_row_end_width);
}

fn column_value_encodings(block: &[u8]) -> Vec<RowV2ColumnValueEncoding> {
    assert_column_only_hybrid(block);
    hybrid_column_value_encodings(block)
}

fn hybrid_column_value_encodings(block: &[u8]) -> Vec<RowV2ColumnValueEncoding> {
    let (column_count, row_end_width) = hybrid_layout(block);
    let row_count = LittleEndian::read_u32(&block[HEADER_ROW_COUNT_OFFSET..]) as usize;
    let column_directory = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let column_area = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let directory = &block[column_directory + row_count * row_end_width..column_area];
    let mut cursor = 0usize;
    let mut encodings = Vec::with_capacity(column_count);
    for _ in 0..column_count {
        read_var_u32(directory, &mut cursor);
        let tag = directory[cursor];
        cursor += 1;
        let encoding = match (tag & 0b0001_1100) >> COLUMN_VALUE_SHIFT {
            0 => RowV2ColumnValueEncoding::NoValues,
            1 => RowV2ColumnValueEncoding::FixedWidth,
            6 => RowV2ColumnValueEncoding::Offset16,
            7 => RowV2ColumnValueEncoding::Offset32,
            4 => RowV2ColumnValueEncoding::Constant,
            5 => RowV2ColumnValueEncoding::Dictionary,
            other => panic!("unknown value encoding {}", other),
        };
        encodings.push(encoding);
        if matches!(tag & 0x83, 2 | 3 | 0x80) {
            read_var_u32(directory, &mut cursor);
        }
        if tag & COLUMN_HAS_AUX != 0 {
            read_var_u32(directory, &mut cursor);
        }
        let inline = tag & COLUMN_INLINE_VALUE != 0;
        if inline {
            let len = read_var_u32(directory, &mut cursor) as usize;
            cursor += len;
        } else if !matches!(
            encoding,
            RowV2ColumnValueEncoding::NoValues | RowV2ColumnValueEncoding::FixedWidth
        ) {
            read_var_u32(directory, &mut cursor);
        }
    }
    assert_eq!(cursor, directory.len());
    encodings
}

fn read_var_u32(bytes: &[u8], cursor: &mut usize) -> u32 {
    let mut value = 0u32;
    for shift in (0..35).step_by(7) {
        let byte = bytes[*cursor];
        *cursor += 1;
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return value;
        }
    }
    panic!("invalid varint")
}

fn first_column_value_stream(
    block: &[u8],
    expected_encoding: RowV2ColumnValueEncoding,
) -> (usize, usize, usize) {
    assert_eq!(
        &block[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()],
        SPLIT_COLUMNS_BLOCK_MAGIC
    );
    assert_eq!(column_value_encodings(block), vec![expected_encoding]);

    let column_directory = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let column_area = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let directory = &block[column_directory..column_area];
    let mut cursor = 0;
    assert_eq!(read_var_u32(directory, &mut cursor), 1);
    let tag = directory[cursor];
    cursor += 1;
    assert_eq!(tag & 0x83, 0, "fixture must use AllValue");
    assert_eq!(tag & COLUMN_HAS_AUX, 0);
    assert_eq!(tag & COLUMN_INLINE_VALUE, 0);
    let value_count = LittleEndian::read_u32(&block[HEADER_ROW_COUNT_OFFSET..]) as usize;
    let value_stream_len = read_var_u32(directory, &mut cursor) as usize;
    assert_eq!(cursor, directory.len());
    let width = match expected_encoding {
        RowV2ColumnValueEncoding::Offset16 => 2,
        RowV2ColumnValueEncoding::Offset32 => 4,
        _ => panic!("expected an offset encoding"),
    };
    assert!(value_stream_len >= value_count * width);
    (column_area, value_count, width)
}

struct FirstColumnBitmapLayout {
    state_start: usize,
    bitmap_bytes: usize,
    rank_start: usize,
    rank_len: usize,
}

fn first_column_bitmap_layout(
    block: &[u8],
    expected_value_count: usize,
) -> FirstColumnBitmapLayout {
    assert_eq!(
        &block[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()],
        SPLIT_COLUMNS_BLOCK_MAGIC
    );
    assert_eq!(
        column_value_encodings(block),
        vec![RowV2ColumnValueEncoding::FixedWidth]
    );
    let column_directory = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let column_area = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let directory = &block[column_directory..column_area];
    let mut cursor = 0;
    assert_eq!(read_var_u32(directory, &mut cursor), 1);
    let tag = directory[cursor];
    cursor += 1;
    assert!(
        matches!(tag & 0x83, 3 | 0x80),
        "fixture must use one value bitmap"
    );
    assert_ne!(tag & COLUMN_HAS_AUX, 0);
    assert_eq!(tag & COLUMN_INLINE_VALUE, 0);
    assert_eq!(
        read_var_u32(directory, &mut cursor) as usize,
        expected_value_count
    );
    assert_eq!(read_var_u32(directory, &mut cursor), 8);
    assert_eq!(cursor, directory.len());
    let row_count = LittleEndian::read_u32(&block[HEADER_ROW_COUNT_OFFSET..]) as usize;
    let state_len = row_count.div_ceil(8);
    let rank_len = 2 * (row_count.div_ceil(64) - 1);
    let state_start = column_area;
    FirstColumnBitmapLayout {
        state_start,
        bitmap_bytes: state_len,
        rank_start: state_start + state_len,
        rank_len,
    }
}

fn first_column_rank_checkpoint(
    block: &[u8],
    checkpoint: usize,
    expected_value_count: usize,
) -> usize {
    let layout = first_column_bitmap_layout(block, expected_value_count);
    assert!(checkpoint > 0, "checkpoint zero is implicit");
    let checkpoint_offset = (checkpoint - 1) * COLUMN_RANK_ENTRY_LEN;
    assert!(checkpoint_offset + COLUMN_RANK_ENTRY_LEN <= layout.rank_len);
    layout.rank_start + checkpoint_offset
}

fn raw_value_offset_layout(block: &[u8], row_count: usize) -> (usize, usize, usize) {
    assert_eq!(
        &block[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()],
        SPLIT_COLUMNS_BLOCK_MAGIC
    );
    let row_area = LittleEndian::read_u32(&block[HEADER_ROW_AREA_OFFSET..]) as usize;
    let key_width = usize::from(block[HEADER_KEY_END_WIDTH_OFFSET]);
    let version_width = usize::from(block[HEADER_VERSION_WIDTH_OFFSET]);
    let tags_start = row_area + row_count * (key_width + version_width);
    let tags_end = tags_start + row_count;
    let raw_count = block[tags_start..tags_end]
        .iter()
        .filter(|tag| **tag & 0b11 == RecordKind::RawValue as u8)
        .count();
    let offset_width = usize::from(block[HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET]);
    let summary_width = usize::from(block[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET])
        + usize::from(block[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET]);
    (
        tags_end + row_count * summary_width,
        raw_count,
        offset_width,
    )
}

fn row_rank_checkpoint(block: &[u8], row_count: usize, checkpoint: usize) -> usize {
    let (offsets_start, raw_count, offset_width) = raw_value_offset_layout(block, row_count);
    offsets_start + raw_count * offset_width + checkpoint * ROW_RANK_ENTRY_LEN
}

fn row_summary_streams(block: &[u8], row_count: usize) -> [(usize, usize); 2] {
    let row_area = LittleEndian::read_u32(&block[HEADER_ROW_AREA_OFFSET..]) as usize;
    let key_width = usize::from(block[HEADER_KEY_END_WIDTH_OFFSET]);
    let version_width = usize::from(block[HEADER_VERSION_WIDTH_OFFSET]);
    let lengths_start = row_area + row_count * (key_width + version_width + 1);
    let length_width = usize::from(block[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET]);
    let count_width = usize::from(block[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET]);
    [
        (lengths_start, length_width),
        (lengths_start + row_count * length_width, count_width),
    ]
}

#[test]
fn split_reports_the_exact_finished_body_size() {
    let mut split = SplitColumnsBlockBuilder::new();

    let first = encoded_value(
        0,
        b"meta",
        11,
        &encode_row(vec![Column::new(
            1,
            ScalarValue::Bytes(Some(b"first".to_vec())),
        )]),
    );
    split.add_entry(b"aa/shared/000", Value::decode(&first), None);

    let second = encoded_value(0, &[], 12, b"raw-value");
    split.add_entry(b"aa/shared/001", Value::decode(&second), None);

    let tombstone = encoded_value(BIT_DELETE, b"t", 13, &[]);
    split.add_entry(b"ab/002", Value::decode(&tombstone), None);

    let inline_blob = encoded_value(BIT_BLOB_REF, &[], 14, &[0; BLOB_REF_WIRE_LEN]);
    split.add_entry(b"zy/003", Value::decode(&inline_blob), None);

    let mut blob_value = Value::new_with_version(b"original blob value", 14);
    blob_value.set_blob_ref();
    split.add_entry(b"zz/004", blob_value, Some(BlobRef::new(9, 10, 11, 19)));

    let size_before_old_version = split.estimated_size();
    split.patch_last_old_version(7);
    assert_eq!(split.estimated_size(), size_before_old_version + 8);

    let mut body = Vec::new();
    split.finish_into(&mut body).unwrap();
    assert_eq!(split.estimated_size(), body.len());
}

#[test]
fn split_dense_to_mixed_raw_keeps_exact_and_monotone_size_accounting() {
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(vec![b'x'; 64])),
    )]);
    let mut rows = (1..=64_i64)
        .map(|handle| {
            (
                encode_row_key(90, handle),
                encoded_value(0, &[], handle as u64, &row),
            )
        })
        .collect::<Vec<_>>();
    let mut builder = SplitColumnsBlockBuilder::new();
    for (key, value) in &rows {
        builder.add_entry(key, Value::decode(value), None);
    }
    let dense_soft_size = builder.estimated_size();
    let mut dense_body = Vec::new();
    builder.finish_into(&mut dense_body).unwrap();
    assert_column_only_hybrid(&dense_body);
    assert_eq!(builder.uncompressed_size(), dense_body.len());

    rows.push((encode_row_key(91, 1), encoded_value(0, &[], 65, &row)));
    let (key, value) = rows.last().unwrap();
    builder.add_entry(key, Value::decode(value), None);
    assert!(builder.estimated_size() >= dense_soft_size);
    let mut mixed_body = Vec::new();
    builder.finish_into(&mut mixed_body).unwrap();
    assert_eq!(mixed_body[HEADER_BLOCK_MODE_OFFSET], BlockMode::Raw as u8);
    assert_eq!(builder.uncompressed_size(), mixed_body.len());
    assert!(builder.estimated_size() >= mixed_body.len());
    assert_round_trip(&mixed_body, &rows);
}

#[test]
fn split_keeps_fitting_column_layout_when_row_layout_exceeds_limit() {
    let mut rows = Vec::new();
    let mut builder = SplitColumnsBlockBuilder::new();
    for index in 0..128_i64 {
        let column_id = index % 3 + 1;
        let row = encode_row(vec![Column::new(
            column_id,
            ScalarValue::Bytes(Some(vec![b'x'; 64])),
        )]);
        let key = encode_row_key(95, index + 1);
        let value = encoded_value(0, &[], index as u64 + 1, &row);
        builder.add_entry(&key, Value::decode(&value), None);
        rows.push((key, value));
    }

    let mut column_body = Vec::new();
    builder.finish_into(&mut column_body).unwrap();
    assert_column_only_hybrid(&column_body);
    let row_body = build_block_with_implicit_columns(&rows, &[]);
    assert!(row_body.len() > column_body.len());

    builder
        .prepare_finish(NO_COMPRESSION, 0, column_body.len())
        .unwrap();
    let mut selected_body = Vec::new();
    builder.finish_into(&mut selected_body).unwrap();
    assert!(selected_body.len() <= column_body.len());
    assert_round_trip(&selected_body, &rows);
}

#[test]
fn split_incremental_size_matches_every_finished_prefix() {
    let mut builder = SplitColumnsBlockBuilder::new();
    let mut rows = Vec::new();
    let mut previous_estimate = 0;
    let mut observed_raw = false;
    let mut observed_column_only = false;
    let mut observed_row_only = false;

    for index in 0..=136usize {
        let key = if index == 136 {
            encode_row_key(96, 1)
        } else {
            encode_row_key(95, index as i64 + 1)
        };
        let value = if matches!(index, 17 | 79) {
            encoded_value(0, &[], index as u64 + 1, b"opaque-value")
        } else {
            let mut columns = Vec::new();
            if index % 5 != 0 {
                let value = if index % 7 == 0 {
                    None
                } else if index % 3 == 0 {
                    Some(b"repeated".to_vec())
                } else {
                    Some(format!("unique-{index:03}").into_bytes())
                };
                columns.push(Column::new(1, ScalarValue::Bytes(value)));
            }
            if index % 4 != 1 {
                let value = (index % 6 != 0).then(|| vec![index as u8; index % 4 + 1]);
                columns.push(Column::new(7, ScalarValue::Bytes(value)));
            }
            if (72..136).contains(&index) {
                let value = (index % 9 != 0).then(|| vec![index as u8]);
                columns.push(Column::new(1000 + index as i64, ScalarValue::Bytes(value)));
            }
            let user_meta: &[u8] = if index % 3 == 0 { b"m" } else { b"" };
            encoded_value(0, user_meta, index as u64 + 1, &encode_row(columns))
        };
        builder.add_entry(&key, Value::decode(&value), None);
        rows.push((key, value));

        let mut body = Vec::new();
        builder.finish_into(&mut body).unwrap();
        assert_eq!(
            builder.uncompressed_size(),
            body.len(),
            "finished size differs at row count {}",
            rows.len()
        );
        let estimate = builder.estimated_size();
        assert!(estimate >= body.len());
        assert!(estimate >= previous_estimate);
        previous_estimate = estimate;
        match body[HEADER_BLOCK_MODE_OFFSET] {
            mode if mode == BlockMode::Raw as u8 => observed_raw = true,
            mode if mode == BlockMode::Hybrid as u8 => {
                let (column_count, row_end_width) = hybrid_layout(&body);
                match (column_count > 0, row_end_width > 0) {
                    (true, false) => observed_column_only = true,
                    (false, true) => observed_row_only = true,
                    _ => panic!("unexpected Hybrid layout"),
                }
            }
            _ => panic!("unknown block mode"),
        }

        if matches!(
            rows.len(),
            1 | 18 | 63 | 64 | 65 | 72 | 96 | 128 | 136 | 137
        ) {
            assert_round_trip(&body, &rows);
        }
    }

    assert!(observed_raw);
    assert!(observed_column_only);
    assert!(observed_row_only);
}

#[test]
fn split_sst_rotation_uses_64k_canonical_body_target() {
    const TARGET_BLOCK_SIZE: usize = 64 * 1024;
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(vec![b'x'; 128])),
    )]);
    let encoded = encoded_value(0, &[], 100, &row);
    let value = Value::decode(&encoded);
    let mut builder = BuilderImpl::<SplitColumnsBlockBuilder>::new_with_block_builder(
        41,
        TARGET_BLOCK_SIZE,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );

    for handle in 1..=20_000 {
        let key = encode_row_key(42, handle);
        builder
            .add_split_columns(InnerKey::from_inner_buf(&key), &value, None)
            .unwrap();
    }
    let mut bytes = Vec::with_capacity(builder.estimated_size());
    builder.finish(0, &mut bytes).unwrap();
    let table = SsTable::new(
        std::sync::Arc::new(InMemFile::new(41, bytes.into())),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let index = table.try_load_index(false).unwrap();

    assert!(index.num_blocks() >= 2);
    let mut block_buf = Vec::new();
    let mut decryption_buf = Vec::new();
    for block_index in 0..index.num_blocks() {
        let body = table
            .load_block(
                &index,
                block_index,
                &mut block_buf,
                &mut decryption_buf,
                false,
            )
            .unwrap();
        assert!(
            body.len() <= TARGET_BLOCK_SIZE,
            "oversized block: {}",
            body.len()
        );
        if block_index + 1 < index.num_blocks() {
            assert!(
                body.len() > 63 * 1024,
                "64 KiB block was prematurely finished at {} bytes",
                body.len()
            );
        }
    }
    assert_eq!(collect_sst_rows(&table).len(), 20_000);
}

#[test]
fn split_sst_cuts_dense_blocks_at_table_boundaries() {
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(vec![b'x'; 64])),
    )]);
    let rows = [91_i64, 92_i64]
        .iter()
        .copied()
        .flat_map(|table_id| {
            (1..=32).map({
                let row = row.clone();
                move |handle| {
                    (
                        encode_row_key(table_id, handle),
                        encoded_value(0, &[], handle as u64, &row),
                    )
                }
            })
        })
        .collect::<Vec<_>>();
    let table = open_in_memory_sst(
        124,
        build_split_sst_bytes(124, 1024, ChecksumType::Crc32c, &rows),
    );
    let index = table.try_load_index(false).unwrap();
    assert_eq!(index.num_blocks(), 2);

    let mut block_buf = Vec::new();
    let mut decryption_buf = Vec::new();
    for block_index in 0..2 {
        let body = table
            .load_block(
                &index,
                block_index,
                &mut block_buf,
                &mut decryption_buf,
                false,
            )
            .unwrap();
        assert_column_only_hybrid(body.as_ref());
        assert_eq!(SplitColumnsBlockView::open(body).unwrap().row_count(), 32);
    }
    assert_eq!(collect_sst_rows(&table).len(), rows.len());
}

fn collect_row(iter: &SplitColumnsBlockIterator) -> Vec<u8> {
    iter.value().get_value().to_vec()
}

fn assert_round_trip(block: &[u8], rows: &[(Vec<u8>, Vec<u8>)]) {
    let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(block)).unwrap();
    assert_eq!(view.row_count(), rows.len());

    let mut iter = open_block_iterator(Bytes::copy_from_slice(block));
    iter.seek_to_first();
    for (key, value) in rows {
        assert!(iter.error().is_none(), "iterator error: {:?}", iter.error());
        assert_eq!(iter.key_equals(InnerKey::from_inner_buf(key)), true);
        let expected = Value::decode(value);
        assert_eq!(iter.value_version(), expected.version);
        assert_eq!(
            iter.value_meta(),
            expected.meta & (BIT_DELETE | BIT_BLOB_REF)
        );
        assert_eq!(iter.value_len(), expected.value_len());
        let actual = iter.value();
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.user_meta(), expected.user_meta());
        assert_eq!(actual.meta, expected.meta & (BIT_DELETE | BIT_BLOB_REF));
        let mut encoded = Vec::new();
        iter.encode_value_into(&mut encoded);
        assert_eq!(encoded, *value);
        if !actual.is_deleted() && !actual.is_blob_ref() {
            assert_eq!(collect_row(&iter), expected.get_value());
        }
        iter.next();
    }
    assert!(matches!(iter.error(), Some(crate::table::Error::Eof)));
}

fn assert_split_point_get(table: &SsTable, key: &[u8], read_version: u64, expected: &[u8]) {
    let mut owner = vec![u8::MAX; expected.len().saturating_add(37)];
    let actual = table
        .get(
            InnerKey::from_inner_buf(key),
            read_version,
            farmhash::fingerprint64(key),
            &mut owner,
            1,
        )
        .unwrap();
    let expected_value = Value::decode(expected);
    assert_eq!(owner.as_slice(), expected);
    assert_eq!(actual.meta, expected_value.meta);
    assert_eq!(actual.version, expected_value.version);
    assert_eq!(actual.user_meta(), expected_value.user_meta());
    assert_eq!(actual.get_value(), expected_value.get_value());
}

#[test]
fn split_hybrid_round_trip_preserves_absent_and_null_columns() {
    let rows = rows_with_repeated_and_random_columns(191);
    let default_body = build_block(&rows);
    assert_row_only_hybrid(&default_body, 2);
    let body = build_block_with_implicit_columns(&rows, &[1, 2]);
    let (column_count, row_end_width) = hybrid_layout(&body);
    assert_eq!(column_count, 2);
    assert_eq!(row_end_width, 2);
    assert_round_trip(&body, &rows);

    let table = build_split_sst(126, &rows);
    for index in [0, 1, 11, 13, 63, 64, 65, 127, 128, 190] {
        assert_split_point_get(&table, &rows[index].0, u64::MAX, &rows[index].1);
    }
}

#[test]
fn split_implicit_mixed_rows_merge_inline_and_column_values() {
    let rows = rows_with_implicit_and_inline_columns();
    let block = build_block_with_implicit_columns(&rows, &[5]);
    let (column_count, row_end_width) = hybrid_layout(&block);
    assert_eq!(column_count, 1);
    assert!(row_end_width > 0);

    // Row zero has three cells, but only IDs 2 and 1000 appear in its row
    // record. ID 5 must be reconstructed from the column directory.
    let row_ends_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let row_records_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let first_row_end = (0..row_end_width).fold(0usize, |end, plane| {
        end | (usize::from(block[row_ends_start + plane * rows.len()]) << (8 * plane))
    });
    let first_record = &block[row_records_start..row_records_start + first_row_end];
    let mut cursor = 0usize;
    assert_eq!(read_var_u32(first_record, &mut cursor), 2);
    let first_tag = read_var_u32(first_record, &mut cursor);
    assert_eq!(first_tag, 2 << 1);
    let first_len = read_var_u32(first_record, &mut cursor) as usize;
    cursor += first_len;
    let second_tag = read_var_u32(first_record, &mut cursor);
    assert_eq!(second_tag, (1000 - 2) << 1);
    let second_len = read_var_u32(first_record, &mut cursor) as usize;
    cursor += second_len;
    assert_eq!(cursor, first_record.len());

    assert_round_trip(&block, &rows);
    let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&block)).unwrap();
    let mut output = Vec::new();
    let mut materialization = RowV2MaterializationBuffer::default();
    for row in [2, 62, 63, 64, 65, 126, 127, 128, 129, 0] {
        let entry = view.row_entry(row).unwrap();
        let user_meta = view.user_meta_for_entry(entry).unwrap();
        view.encode_value_for_point_get(entry, user_meta, &mut output, &mut materialization)
            .unwrap();
        assert_eq!(output, rows[row].1, "point read row {row}");
    }
    let mut iter = open_block_iterator(Bytes::from(block));
    for row in [2, 62, 63, 64, 65, 126, 127, 128, 129, 0] {
        iter.seek(InnerKey::from_inner_buf(&rows[row].0));
        assert!(iter.error().is_none(), "row {row}: {:?}", iter.error());
        assert!(iter.key_equals(InnerKey::from_inner_buf(&rows[row].0)));
        let mut encoded = Vec::new();
        iter.encode_value_into(&mut encoded);
        assert_eq!(encoded, rows[row].1, "row {row}");
    }
    iter.seek_to_last();
    for (key, encoded) in rows.iter().rev() {
        assert!(iter.key_equals(InnerKey::from_inner_buf(key)));
        let mut actual = Vec::new();
        iter.encode_value_into(&mut actual);
        assert_eq!(actual, *encoded);
        iter.prev();
    }
    assert!(matches!(iter.error(), Some(crate::table::Error::Eof)));
}

#[test]
fn split_hybrid_scan_preserves_values_across_checkpoints_and_navigation() {
    let rows = rows_with_implicit_and_inline_columns();
    for selected in [&[][..], &[5][..], &[2, 1000][..], &[2, 5, 1000][..]] {
        let block = build_block_with_implicit_columns(&rows, selected);
        let mut iter = open_block_iterator(Bytes::from(block));

        // Cover row-only and mixed Hybrid, including empty inline records.
        // Reading every value keeps the available forward cursors active across
        // both 64-row checkpoints.
        iter.seek_to_first();
        for (row, (_, encoded)) in rows.iter().enumerate() {
            let expected = Value::decode(encoded);
            assert_eq!(iter.value().get_value(), expected.get_value(), "row {row}");
            iter.next();
        }
        assert!(matches!(iter.error(), Some(crate::table::Error::Eof)));

        // Skipping a value or seeking backward must use random row positioning
        // before the next sequential value can reuse a cursor.
        for start in [62usize, 126] {
            iter.seek(InnerKey::from_inner_buf(&rows[start].0));
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[start].1).get_value()
            );
            iter.next();
            iter.next();
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[start + 2].1).get_value()
            );
            iter.prev();
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[start + 1].1).get_value()
            );
            iter.next();
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[start + 2].1).get_value()
            );
        }
    }
}

#[test]
fn split_hybrid_length_needs_no_preparation_and_value_encodes_once() {
    let rows = rows_with_implicit_and_inline_columns();
    for selected in [&[][..], &[5][..], &[2, 5, 1000][..]] {
        let block = build_block_with_implicit_columns(&rows, selected);
        let mut iter = open_block_iterator(Bytes::from(block));
        iter.seek_to_first();
        let mut encodings = 0;
        for (row, (_, encoded)) in rows.iter().enumerate() {
            let expected = Value::decode(encoded);
            assert_eq!(iter.value_version(), expected.version);
            assert_eq!(iter.value_meta(), expected.meta);
            assert_eq!(iter.materialization_counts(), (encodings, encodings));

            assert_eq!(iter.value_len(), expected.value_len());
            assert_eq!(iter.value_len(), expected.value_len());
            assert_eq!(iter.materialization_counts(), (encodings, encodings));

            // Length-only rows do not advance materialization cursors. A later
            // value read must still handle absent/NULL rows and checkpoints.
            if !row.is_multiple_of(3) {
                let value = iter.value();
                assert_eq!(value.get_value(), expected.get_value());
                let pointer = value.get_value().as_ptr();
                assert_eq!(iter.value_len(), expected.value_len());
                assert_eq!(iter.value().get_value().as_ptr(), pointer);
                assert_eq!(value.get_value(), expected.get_value());
                encodings += 1;
                assert_eq!(iter.materialization_counts(), (encodings, encodings));
            }
            iter.next();
        }
        assert!(matches!(iter.error(), Some(crate::table::Error::Eof)));

        // An unread row, backward navigation, and a seek must not reuse the
        // prepared cells or forward rank belonging to a different row.
        for start in [62usize, 126] {
            iter.seek(InnerKey::from_inner_buf(&rows[start].0));
            assert_eq!(iter.value_len(), Value::decode(&rows[start].1).value_len());
            iter.next();
            iter.next();
            let before = iter.materialization_counts();
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[start + 2].1).get_value()
            );
            assert_eq!(iter.materialization_counts(), (before.0 + 1, before.1 + 1));
            iter.prev();
            assert_eq!(
                iter.value_len(),
                Value::decode(&rows[start + 1].1).value_len()
            );
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[start + 1].1).get_value()
            );
            iter.seek_to_first();
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[0].1).get_value()
            );
        }
    }
}

#[test]
fn split_hybrid_summary_does_not_prepare_the_row_for_point_get() {
    let rows = rows_with_implicit_and_inline_columns();
    let block = build_block_with_implicit_columns(&rows, &[5]);
    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    let mut output = Vec::new();
    for row in [0, 1, 2, 63, 64, 65, 127, 128, 129, 0] {
        let mut buffer = RowV2MaterializationBuffer::default();
        let entry = view.row_entry(row).unwrap();
        let expected = Value::decode(&rows[row].1);
        let before = buffer.work_counts();
        assert_eq!(
            view.row_summary(entry).unwrap().logical_len,
            expected.value_len()
        );
        assert!(buffer.value().is_empty());
        assert_eq!(buffer.work_counts(), before);

        // Point gets encode into the caller's allocation and leave the
        // iterator's RowV2 allocation unmaterialized.
        view.encode_value_for_point_get(entry, expected.user_meta(), &mut output, &mut buffer)
            .unwrap();
        assert_eq!(output, rows[row].1);
        assert!(buffer.value().is_empty());
        assert_eq!(buffer.work_counts(), (before.0 + 1, before.1 + 1));

        view.materialize_row_for_entry(entry, &mut buffer).unwrap();
        assert_eq!(buffer.value(), expected.get_value());
        view.materialize_row_for_entry(entry, &mut buffer).unwrap();
        assert_eq!(buffer.work_counts(), (before.0 + 1, before.1 + 2));
    }
}

#[test]
fn split_hybrid_row_summaries_preserve_lengths_and_counts_at_width_boundaries() {
    for (column_count, value_len, length_width, count_width) in [
        (1, 8, 1, 1),
        (1, 300, 2, 1),
        (1, 70_000, 4, 1),
        (300, 1, 2, 2),
    ] {
        let columns = (1..=column_count)
            .map(|id| Column::new(id, ScalarValue::Bytes(Some(vec![b'x'; value_len]))))
            .collect();
        let rows = vec![
            (
                encode_row_key(320, 1),
                encoded_value(0, &[], 1, &encode_row(columns)),
            ),
            (
                encode_row_key(320, 2),
                encoded_value(
                    0,
                    &[],
                    2,
                    &encode_row(vec![Column::new(1, ScalarValue::Bytes(None))]),
                ),
            ),
            (
                encode_row_key(320, 3),
                encoded_value(0, &[], 3, &encode_row(Vec::new())),
            ),
        ];
        let block = build_block_with_implicit_columns(&rows, &[]);
        assert_eq!(block[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET], length_width);
        assert_eq!(block[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET], count_width);
        let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&block)).unwrap();
        for (row, present_count) in [column_count as usize, 1, 0].iter().copied().enumerate() {
            let summary = view.row_summary(view.row_entry(row).unwrap()).unwrap();
            assert_eq!(summary.logical_len, Value::decode(&rows[row].1).value_len());
            assert_eq!(summary.present_count, present_count);
        }
        assert_round_trip(&block, &rows);
    }
}

#[test]
fn split_hybrid_rejects_inconsistent_row_summaries_when_materializing() {
    let rows = rows_with_implicit_and_inline_columns();
    let block = build_block_with_implicit_columns(&rows, &[5]);
    for (stream_start, _) in row_summary_streams(&block, rows.len()) {
        let mut corrupted = block.clone();
        // Both replacements remain within the legal summary bounds. Their
        // disagreement with field data is detected only during full-row access.
        corrupted[stream_start] ^= 1;
        let view = SplitColumnsBlockView::open(Bytes::from(corrupted)).unwrap();
        let entry = view.row_entry(0).unwrap();
        view.row_summary(entry).unwrap();
        let mut materialization = RowV2MaterializationBuffer::default();
        let error = view
            .materialize_row_for_entry(entry, &mut materialization)
            .unwrap_err();
        assert!(error.to_string().contains("row summary"));
        assert!(materialization.value().is_empty());
    }
}

#[test]
fn split_hybrid_rejects_row_summaries_for_non_row_v2_records() {
    let mut rows = rows_with_implicit_and_inline_columns();
    rows[1].1 = encoded_value(0, &[], 2, b"raw-value");
    rows[2].1 = encoded_value(BIT_DELETE, &[], 3, &[]);
    rows[3].1 = encoded_value(BIT_BLOB_REF, &[], 4, &[0; BLOB_REF_WIRE_LEN]);
    let block = build_block_with_implicit_columns(&rows, &[5]);
    assert_round_trip(&block, &rows);
    for (stream_start, width) in row_summary_streams(&block, rows.len()) {
        for row in 1..=3 {
            for plane in 0..width {
                assert_eq!(block[stream_start + plane * rows.len() + row], 0);
            }
            let mut corrupted = block.clone();
            corrupted[stream_start + row] = 1;
            SplitColumnsBlockView::open(Bytes::from(corrupted)).unwrap_err();
        }
    }
}

#[test]
fn split_full_projection_selects_the_byte_path_without_preparing_the_row() {
    let rows = vec![
        (
            encode_row_key(319, 1),
            encoded_value(
                0,
                &[],
                1,
                &encode_row(vec![
                    Column::new(1, ScalarValue::Bytes(Some(vec![b'x'; 20]))),
                    Column::new(2, ScalarValue::Bytes(None)),
                    Column::new(3, ScalarValue::Int(Some(7))),
                ]),
            ),
        ),
        (
            encode_row_key(319, 2),
            encoded_value(
                0,
                &[],
                1,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![b'y'; 20])),
                )]),
            ),
        ),
    ];
    for selected in [&[][..], &[1][..], &[1, 2, 3][..]] {
        let body = build_block_with_implicit_columns(&rows, selected);
        let mut iter = open_block_iterator(Bytes::from(body));
        iter.seek_to_first();

        // Explicit NULL counts as present. Choosing the byte path retains no
        // row view and does not prepare the row until value() is called.
        assert!(iter.row_value(3).is_none());
        assert_eq!(iter.materialization_counts(), (0, 0));
        assert_eq!(iter.view_owner_count(), 1);
        assert_eq!(
            iter.value().get_value(),
            Value::decode(&rows[0].1).get_value()
        );
        assert_eq!(iter.materialization_counts(), (1, 1));
        assert!(iter.row_value(3).is_none());
        assert_eq!(
            iter.value().get_value(),
            Value::decode(&rows[0].1).get_value()
        );
        assert_eq!(iter.materialization_counts(), (1, 1));

        // A narrower projection can retain a row view without another
        // preparation or encoding, even after byte access.
        assert!(iter.row_value(2).is_some());
        assert_eq!(iter.materialization_counts(), (1, 1));

        // Missing fields are excluded from the next row's present count.
        iter.next();
        assert!(iter.row_value(1).is_none());
        assert_eq!(iter.materialization_counts(), (1, 1));
        assert_eq!(
            iter.value().get_value(),
            Value::decode(&rows[1].1).get_value()
        );
        assert_eq!(iter.materialization_counts(), (2, 2));
    }
}

#[test]
fn split_row_views_prepare_inline_fields_only_when_requested() {
    let rows = rows_with_implicit_and_inline_columns();
    let block = build_block_with_implicit_columns(&rows, &[5]);
    let mut iter = open_block_iterator(Bytes::from(block));
    let requested = RequestedColumns::new(vec![5]);
    let mut retained = Vec::new();
    let mut scratch = Vec::new();

    // These selected-column cells cover a value, a missing field, and NULL.
    // Neither keeping a view nor reading its column cell needs inline fields.
    for (read, index) in [0, 63, 64].iter().copied().enumerate() {
        iter.seek(InnerKey::from_inner_buf(&rows[index].0));
        assert_eq!(iter.value_len(), Value::decode(&rows[index].1).value_len());
        let value = iter.row_value(0).unwrap().value;
        let RowValue::Columns(row) = &value else {
            panic!("mixed Hybrid row must retain field access");
        };
        let lookups = iter.column_lookup_counts();
        row.set_requested_columns(&requested);
        assert_eq!(iter.column_lookup_counts(), lookups);
        let expected = Value::decode(&rows[index].1);
        let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
        let expected_cell = match index {
            63 => RowCell::Missing,
            64 => RowCell::Null,
            _ => RowCell::Value(expected_row.get(5).unwrap().unwrap()),
        };
        assert_eq!(row.cell(5, &mut scratch).unwrap(), expected_cell);
        assert_eq!(iter.column_lookup_counts(), (read + 1, 1));
        assert_eq!(iter.indexed_inline_rows(), 0);
        assert_eq!(iter.inline_index_counts(), (0, 0));
        assert_eq!(iter.materialization_counts(), (0, 0));
        retained.push(value);
    }

    let RowValue::Columns(first) = &retained[0] else {
        unreachable!();
    };
    for id in [1000, 2, 1000, 1] {
        let expected = Value::decode(&rows[0].1);
        let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
        let expected_cell = expected_row
            .get(id)
            .unwrap()
            .map_or(RowCell::Missing, RowCell::Value);
        assert_eq!(first.cell(id, &mut scratch).unwrap(), expected_cell);
        assert_eq!(iter.indexed_inline_rows(), 1);
        assert_eq!(iter.materialization_counts(), (0, 0));
    }
    drop(iter);
    for (value, index) in retained.into_iter().zip([0, 63, 64]) {
        assert_eq!(
            value.try_into_bytes().unwrap(),
            Value::decode(&rows[index].1).get_value()
        );
    }
}

#[test]
fn split_row_views_defer_and_bound_projected_inline_indexes() {
    let rows = rows_with_implicit_and_inline_columns();
    let body = build_block_with_implicit_columns(&rows, &[5]);
    let mut iter = open_block_iterator(Bytes::from(body));
    let requested = RequestedColumns::new(vec![5, 4, 2, 2]);
    let later_requested = RequestedColumns::new(vec![1000]);
    let mut retained = Vec::new();
    let mut scratch = Vec::new();
    assert_eq!(requested.ids(), &[2, 4, 5]);

    for index in [0, 1, 2, 63, 64] {
        iter.seek(InnerKey::from_inner_buf(&rows[index].0));
        let value = iter.row_value(0).unwrap().value;
        let RowValue::Columns(row) = &value else {
            panic!("mixed Hybrid row must retain field access");
        };
        row.set_requested_columns(&requested);
        row.cell(5, &mut scratch).unwrap();
        assert_eq!(iter.indexed_inline_rows(), 0);
        assert_eq!(iter.inline_index_counts(), (0, 0));
        retained.push((index, value));
    }

    // Only requested, present inline cells occupy entries. The same projected
    // index distinguishes NULL from missing without storing missing IDs.
    for (index, value) in &retained {
        let RowValue::Columns(row) = value else {
            unreachable!();
        };
        let expected = Value::decode(&rows[*index].1);
        let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
        let expected_cell = if let Some(bytes) = expected_row.get(2).unwrap() {
            RowCell::Value(bytes)
        } else if expected_row.search_in_null_ids(2) {
            RowCell::Null
        } else {
            RowCell::Missing
        };
        assert_eq!(row.cell(2, &mut scratch).unwrap(), expected_cell);
        assert_eq!(row.cell(4, &mut scratch).unwrap(), RowCell::Missing);
    }
    assert_eq!(iter.indexed_inline_rows(), retained.len());
    assert_eq!(iter.inline_index_counts(), (3, 0));

    // A later hint cannot reinterpret the existing index. Uncovered fields
    // remain readable through a complete, validated scan of the inline record.
    for (fallbacks, (index, value)) in retained.iter().enumerate() {
        let RowValue::Columns(row) = value else {
            unreachable!();
        };
        row.set_requested_columns(&later_requested);
        let expected = Value::decode(&rows[*index].1);
        let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
        let expected_cell = if let Some(bytes) = expected_row.get(1000).unwrap() {
            RowCell::Value(bytes)
        } else if expected_row.search_in_null_ids(1000) {
            RowCell::Null
        } else {
            RowCell::Missing
        };
        assert_eq!(row.cell(1000, &mut scratch).unwrap(), expected_cell);
        assert_eq!(iter.inline_index_counts(), (3, fallbacks + 1));
    }
    assert_eq!(iter.materialization_counts(), (0, 0));
    drop(iter);
    for (index, value) in retained {
        assert_eq!(
            value.try_into_bytes().unwrap(),
            Value::decode(&rows[index].1).get_value()
        );
    }
}

#[test]
fn split_row_views_keep_full_inline_indexes_after_late_projection_hints() {
    let rows = rows_with_implicit_and_inline_columns();
    let mut iter = open_block_iterator(Bytes::from(build_block_with_implicit_columns(&rows, &[5])));
    iter.seek_to_first();
    let value = iter.row_value(0).unwrap().value;
    let RowValue::Columns(row) = &value else {
        panic!("mixed Hybrid row must retain field access");
    };
    let mut scratch = Vec::new();
    row.cell(2, &mut scratch).unwrap();
    assert_eq!(iter.inline_index_counts(), (2, 0));
    row.set_requested_columns(&RequestedColumns::new(vec![2]));
    let expected = Value::decode(&rows[0].1);
    let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
    assert_eq!(
        row.cell(1000, &mut scratch).unwrap(),
        RowCell::Value(expected_row.get(1000).unwrap().unwrap())
    );
    assert_eq!(iter.indexed_inline_rows(), 1);
    assert_eq!(iter.inline_index_counts(), (2, 0));
}

#[test]
fn split_row_views_preserve_cells_after_iterator_navigation_and_drop() {
    let rows = rows_with_implicit_and_inline_columns();
    for selected in [&[][..], &[5][..], &[2, 5, 1000][..]] {
        let block = build_block_with_implicit_columns(&rows, selected);
        let mut iter = open_block_iterator(Bytes::from(block));
        let mut retained = Vec::new();
        for row in [0, 1, 2, 63, 64, 65, 127, 128, 129, 0] {
            iter.seek(InnerKey::from_inner_buf(&rows[row].0));
            let expected = Value::decode(&rows[row].1);
            let entry = iter.row_value(0).expect("Hybrid row view");
            assert_eq!(entry.version, expected.version);
            assert_eq!(entry.meta, expected.meta);
            assert_eq!(entry.user_meta, expected.user_meta());
            assert_eq!(entry.value.len(), expected.value_len());
            retained.push((row, entry.value));
        }
        assert_eq!(iter.materialization_counts(), (0, 0));
        drop(iter);

        // These views own their backing even after backward seeks and after
        // the iterator has released its block reference.
        let mut scratch = Vec::new();
        for (row, value) in retained {
            let expected = Value::decode(&rows[row].1);
            let row_slice = RowSlice::from_bytes(expected.get_value()).unwrap();
            let RowValue::Columns(columns) = &value else {
                panic!("Hybrid row must retain its column backing");
            };
            for id in [-1, 0, 1, 2, 3, 5, 999, 1000, 1001, i64::MAX] {
                let expected_cell = if let Some(bytes) = row_slice.get(id).unwrap() {
                    RowCell::Value(bytes)
                } else if row_slice.search_in_null_ids(id) {
                    RowCell::Null
                } else {
                    RowCell::Missing
                };
                assert_eq!(columns.cell(id, &mut scratch).unwrap(), expected_cell);
            }
            assert_eq!(value.try_as_bytes().unwrap(), expected.get_value());
            assert_eq!(value.try_into_bytes().unwrap(), expected.get_value());
        }
    }
}

#[test]
fn split_row_views_index_inline_fields_for_arbitrary_projection_order() {
    let rows = (0..8usize)
        .map(|row| {
            let columns = (1..=1000i64)
                .filter_map(|id| {
                    let selector = row + id as usize;
                    if selector.is_multiple_of(17) {
                        return None;
                    }
                    let value = if selector.is_multiple_of(19) {
                        None
                    } else if selector.is_multiple_of(23) {
                        Some(Vec::new())
                    } else {
                        Some(vec![(row ^ id as usize) as u8; 8])
                    };
                    Some(Column::new(id, ScalarValue::Bytes(value)))
                })
                .collect();
            let value = encode_row(columns);
            (
                encode_row_key(317, row as i64),
                encoded_value(0, &[], row as u64 + 1, &value),
            )
        })
        .collect::<Vec<_>>();
    // Interleaved selected IDs exercise lookups across inline and column-owned
    // fields, including absent selected cells.
    let selected = (1..=1000u32).step_by(2).collect::<Vec<_>>();
    let body = build_block_with_implicit_columns(&rows, &selected);
    let mut iter = open_block_iterator(Bytes::from(body));
    iter.seek_to_first();
    let mut retained = Vec::new();
    while iter.error().is_none() {
        retained.push(iter.row_value(0).unwrap().value);
        iter.next();
    }
    assert_eq!(iter.materialization_counts(), (0, 0));
    assert_eq!(iter.indexed_inline_rows(), 0);
    drop(iter);

    let mut scratch = Vec::new();
    for (value, (_, encoded)) in retained.into_iter().zip(rows) {
        let expected = Value::decode(&encoded);
        let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
        let RowValue::Columns(row) = &value else {
            panic!("mixed Hybrid row must retain field access");
        };
        for id in (0..1000)
            .map(|slot| (slot * 97) % 1000 + 1)
            .chain([0, -1, 1001])
        {
            let expected_cell = if let Some(bytes) = expected_row.get(id).unwrap() {
                RowCell::Value(bytes)
            } else if expected_row.search_in_null_ids(id) {
                RowCell::Null
            } else {
                RowCell::Missing
            };
            assert_eq!(row.cell(id, &mut scratch).unwrap(), expected_cell);
        }
        assert_eq!(value.try_into_bytes().unwrap(), expected.get_value());
    }
}

#[test]
fn split_row_views_preserve_empty_and_byte_plane_cells() {
    let rows: Vec<_> = (0..130usize)
        .map(|row| {
            let value = encode_row(vec![
                Column::new(1, ScalarValue::Bytes(Some(Vec::new()))),
                Column::new(2, ScalarValue::Bytes(None)),
                Column::new(3, ScalarValue::Bytes(Some(mixed_column_value(row, 3, 20)))),
            ]);
            (
                encode_row_key(315, row as i64),
                encoded_value(0, &[], row as u64 + 1, &value),
            )
        })
        .collect();
    for selected in [&[1, 2, 3][..], &[3][..]] {
        let block = build_block_with_implicit_columns(&rows, selected);
        let mut iter = open_block_iterator(Bytes::from(block));
        iter.seek_to_first();
        let mut scratch = Vec::new();
        for (_, encoded) in &rows {
            let value = iter.row_value(0).unwrap().value;
            let RowValue::Columns(row) = value else {
                panic!("Hybrid row must retain its column backing");
            };
            let expected = Value::decode(encoded);
            let expected = RowSlice::from_bytes(expected.get_value()).unwrap();
            assert_eq!(row.cell(1, &mut scratch).unwrap(), RowCell::Value(&[]));
            assert_eq!(row.cell(2, &mut scratch).unwrap(), RowCell::Null);
            assert_eq!(
                row.cell(3, &mut scratch).unwrap(),
                RowCell::Value(expected.get(3).unwrap().unwrap())
            );
            assert_eq!(scratch.len(), 20, "only the byte-plane cell is gathered");
            assert_eq!(row.cell(4, &mut scratch).unwrap(), RowCell::Missing);
            iter.next();
        }
        assert_eq!(iter.materialization_counts(), (0, 0));
    }
}

#[test]
fn split_row_views_reject_inline_ids_owned_by_columns() {
    let rows = rows_with_implicit_and_inline_columns();
    let mut block = build_block_with_implicit_columns(&rows, &[5]);
    let row_records = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    block[row_records + 1] = 5 << 1;
    let mut iter = open_block_iterator(Bytes::from(block));
    iter.seek_to_first();
    let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
        panic!("mixed Hybrid row must retain field access");
    };
    // Column access does not inspect unrelated inline bytes. A request for an
    // inline field validates its record and rejects the duplicated selected ID.
    let mut scratch = Vec::new();
    assert!(matches!(
        row.cell(5, &mut scratch).unwrap(),
        RowCell::Value(_)
    ));
    row.cell(2, &mut scratch).unwrap_err();
    assert_eq!(iter.materialization_counts(), (0, 0));
}

#[test]
fn split_projected_inline_indexes_validate_unrequested_tail_fields() {
    let rows = rows_with_implicit_and_inline_columns();
    let body = build_block_with_implicit_columns(&rows, &[5]);
    let row_records = LittleEndian::read_u32(&body[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let mut cursor = row_records;
    assert_eq!(read_var_u32(&body, &mut cursor), 2);
    assert_eq!(read_var_u32(&body, &mut cursor), 2 << 1);
    let first_len = read_var_u32(&body, &mut cursor) as usize;
    cursor += first_len;
    let second_tag = cursor;
    assert_eq!(read_var_u32(&body, &mut cursor), (1000 - 2) << 1);
    let second_len = cursor;

    for (offset, replacement) in [(row_records, 1), (second_tag, 0), (second_len, u8::MAX)] {
        let mut corrupted = body.clone();
        corrupted[offset] = replacement;
        let mut iter = open_block_iterator(Bytes::from(corrupted));
        iter.seek_to_first();
        let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
            panic!("mixed Hybrid row must retain field access");
        };
        row.set_requested_columns(&RequestedColumns::new(vec![2]));
        let mut scratch = Vec::new();
        assert!(matches!(
            row.cell(5, &mut scratch).unwrap(),
            RowCell::Value(_)
        ));
        // Field 2 is intact, but its lookup must still validate the unrequested
        // tail and the exact record extent before publishing an index.
        for _ in 0..2 {
            row.cell(2, &mut scratch).unwrap_err();
        }
        assert_eq!(iter.indexed_inline_rows(), 0);
        assert_eq!(iter.inline_index_counts(), (0, 0));
        assert_eq!(iter.materialization_counts(), (0, 0));
    }
}

#[test]
fn split_row_views_keep_cache_weight_fixed_while_sharing_the_directory() {
    let rows = rows_with_implicit_and_inline_columns();
    let body = Bytes::from(build_block_with_implicit_columns(&rows, &[5]));
    let body_len = body.len();
    let block = DataBlockHandle::prepare(BlockFormat::SplitColumnsBlock, body).unwrap();
    let cached = CacheItem::from_data_block(block);
    let cache_weight = cached.payload_size();
    // The single selected column owns one compact entry and ID, shared by
    // full-row and projected reads.
    assert_eq!(
        cache_weight,
        body_len
            + std::mem::size_of::<SplitColumnsBlockView>()
            + 2 * std::mem::size_of::<usize>()
            + 20
    );
    let mut iter =
        SplitColumnsBlockIterator::attach(DataBlockHandle::from_cache_item(cached.clone()), None)
            .unwrap();
    iter.seek_to_first();
    iter.value_len();
    iter.value();
    let owners = iter.view_owner_count();
    assert_eq!(cached.payload_size(), cache_weight);

    let first = iter.row_value(0).unwrap().value;
    assert_eq!(iter.view_owner_count(), owners + 1);
    iter.next();
    let second = iter.row_value(0).unwrap().value;
    assert_eq!(iter.view_owner_count(), owners + 2);
    assert_eq!(cached.payload_size(), cache_weight);
    drop(first);
    assert_eq!(iter.view_owner_count(), owners + 1);
    drop(second);
    assert_eq!(iter.view_owner_count(), owners);
}

#[test]
fn split_cache_uses_no_directory_memory_for_raw_or_row_only_blocks() {
    let raw_rows = vec![(
        encode_row_key(315, 1),
        encoded_value(0, &[], 1, b"raw value"),
    )];
    let hybrid_rows = rows_with_implicit_and_inline_columns();
    for body in [
        build_block(&raw_rows),
        build_block_with_implicit_columns(&hybrid_rows, &[]),
    ] {
        let body_len = body.len();
        let block = DataBlockHandle::prepare(BlockFormat::SplitColumnsBlock, body.into()).unwrap();
        let cached = CacheItem::from_data_block(block);
        assert_eq!(
            cached.payload_size(),
            body_len
                + std::mem::size_of::<SplitColumnsBlockView>()
                + 2 * std::mem::size_of::<usize>()
        );
    }
}

#[test]
fn split_retained_rows_keep_the_shared_directory_after_cache_eviction() {
    let rows = rows_with_constant_column(130);
    let cache = super::BlockCache::new(super::BlockCacheType::Quick, 1024 * 1024, 64 * 1024);
    let table = SsTable::new(
        std::sync::Arc::new(InMemFile::new(
            316,
            build_split_sst_bytes(316, 64 * 1024, ChecksumType::Crc32c, &rows).into(),
        )),
        cache.clone(),
        EncryptionState::Disabled,
    )
    .unwrap();
    let mut first_iter = table.new_iterator(false, true);
    first_iter.rewind().unwrap();
    let cache_weight = cache.weighted_size();
    assert!(cache_weight > 0);
    let first = first_iter.row_value(0).unwrap().value;
    assert!(matches!(&first, RowValue::Columns(_)));
    assert_eq!(cache.weighted_size(), cache_weight);

    let mut second_iter = table.new_iterator(false, true);
    second_iter.rewind().unwrap();
    let second = second_iter.row_value(0).unwrap().value;
    assert_eq!(cache.weighted_size(), cache_weight);

    // Eviction drops the cache's owner, but both independently created row
    // views must keep the immutable block and its shared directory alive.
    drop(first_iter);
    drop(second_iter);
    drop(table);
    cache.set_capacity(0).unwrap();
    assert_eq!(cache.weighted_size(), 0);
    for value in [first, second] {
        assert_eq!(
            value.try_into_bytes().unwrap(),
            Value::decode(&rows[0].1).get_value()
        );
    }
}

#[test]
fn split_row_views_keep_raw_records_on_the_byte_path() {
    let rows = vec![
        (
            encode_row_key(315, 1),
            encoded_value(0, &[], 1, b"raw value"),
        ),
        (
            encode_row_key(315, 2),
            encoded_value(BIT_DELETE, &[], 2, &[]),
        ),
        (
            encode_row_key(315, 3),
            encoded_value(BIT_BLOB_REF, &[], 3, &[0; BLOB_REF_WIRE_LEN]),
        ),
    ];
    let mut iter = open_block_iterator(Bytes::from(build_block(&rows)));
    iter.seek_to_first();
    for (_, encoded) in &rows {
        assert!(iter.row_value(0).is_none());
        assert_eq!(iter.view_owner_count(), 1);
        assert_eq!(iter.value().get_value(), Value::decode(encoded).get_value());
        iter.next();
    }
}

#[test]
fn split_hybrid_scan_rejects_trailing_record_bytes_and_clears_cursors() {
    let rows = rows_with_implicit_and_inline_columns();
    for selected in [&[][..], &[5][..]] {
        let mut block = build_block_with_implicit_columns(&rows, selected);
        let (_, row_end_width) = hybrid_layout(&block);
        let ends_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
        let records_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
        let first_end = (0..row_end_width).fold(0usize, |end, plane| {
            end | (usize::from(block[ends_start + plane * rows.len()]) << (8 * plane))
        });
        // Row one still has inline bytes, but claims to contain no cells.
        block[records_start + first_end] = 0;
        let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
        let mut buffer = RowV2MaterializationBuffer::default();
        let first = view.row_entry(0).unwrap();
        view.materialize_row_for_entry(first, &mut buffer).unwrap();
        assert_eq!(buffer.value(), Value::decode(&rows[0].1).get_value());
        view.materialize_row_for_entry(view.row_entry(1).unwrap(), &mut buffer)
            .unwrap_err();
        assert!(buffer.value().is_empty());
        // A failed row must not leave a cursor eligible for the next read.
        view.materialize_row_for_entry(view.row_entry(2).unwrap(), &mut buffer)
            .unwrap();
        assert_eq!(buffer.value(), Value::decode(&rows[2].1).get_value());
    }
}

#[test]
fn split_implicit_mixed_rows_reject_duplicate_column_id() {
    let rows = rows_with_implicit_and_inline_columns();
    let mut block = build_block_with_implicit_columns(&rows, &[5]);
    let (column_count, row_end_width) = hybrid_layout(&block);
    assert_eq!(column_count, 1);
    assert!(row_end_width > 0);

    let row_records_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    assert_eq!(block[row_records_start], 2); // Two inline cells in row zero.
    assert_eq!(block[row_records_start + 1], 2 << 1); // First ID is 2.
    block[row_records_start + 1] = 5 << 1; // Duplicate the directory's ID 5.

    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    let mut materialization = RowV2MaterializationBuffer::default();
    view.materialize_row_for_entry(view.row_entry(0).unwrap(), &mut materialization)
        .unwrap_err();
}

#[test]
fn split_implicit_mixed_rows_merge_multiple_columns() {
    let rows = rows_with_implicit_and_inline_columns();
    let block = build_block_with_implicit_columns(&rows, &[5, 1000]);
    let (column_count, row_end_width) = hybrid_layout(&block);
    assert_eq!(column_count, 2);
    assert!(row_end_width > 0);
    let records_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    assert_eq!(block[records_start], 1, "only column 2 remains in row zero");
    assert_eq!(block[records_start + 1], 2 << 1);

    assert_round_trip(&block, &rows);
    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    let mut output = Vec::new();
    let mut materialization = RowV2MaterializationBuffer::default();
    for row in [0, 1, 2, 3, 63, 64, 65, 127, 128, 129] {
        let entry = view.row_entry(row).unwrap();
        let user_meta = view.user_meta_for_entry(entry).unwrap();
        view.encode_value_for_point_get(entry, user_meta, &mut output, &mut materialization)
            .unwrap();
        assert_eq!(output, rows[row].1, "point read row {row}");
    }
}

#[test]
fn split_sst_selects_implicit_mixed_rows_with_compression() {
    const FILE_ID: u64 = 315;
    let rows = rows_with_repeated_and_random_columns(191);
    let expected = rows
        .iter()
        .map(|(key, encoded)| {
            let value = Value::decode(encoded);
            (key.clone(), value.version, value.get_value().to_vec())
        })
        .collect::<Vec<_>>();

    for (codec_name, compression_type, compression_level) in
        [("LZ4", LZ4_COMPRESSION, 0), ("Zstd3", ZSTD_COMPRESSION, 3)]
    {
        // Use the ordinary SST builder, so layout selection follows the
        // production write path rather than a forced test layout.
        let bytes = build_split_sst_bytes_with_compression(
            FILE_ID,
            64 * 1024,
            compression_type,
            compression_level,
            ChecksumType::Crc32c,
            &rows,
        );
        let table = open_in_memory_sst(FILE_ID, bytes);
        let index = table.try_load_index(false).unwrap();
        let mut block_buf = Vec::new();
        let mut decryption_buf = Vec::new();
        let mut saw_implicit_mixed = false;
        for block_index in 0..index.num_blocks() {
            let body = table
                .load_block(
                    &index,
                    block_index,
                    &mut block_buf,
                    &mut decryption_buf,
                    false,
                )
                .unwrap();
            if body[HEADER_BLOCK_MODE_OFFSET] == BlockMode::Hybrid as u8 {
                let (column_count, row_end_width) = hybrid_layout(body.as_ref());
                saw_implicit_mixed |= column_count > 0 && row_end_width > 0;
            }
        }
        assert!(
            saw_implicit_mixed,
            "{} selected no implicit mixed block",
            codec_name
        );
        assert_eq!(collect_sst_rows(&table), expected, "{codec_name} scan");
        for (key, encoded) in &rows {
            assert_split_point_get(&table, key, u64::MAX, encoded);
        }
    }
}

#[test]
fn split_hybrid_incremental_size_matches_every_finished_prefix() {
    // Column 1 has nonperiodic repeats, with an absent row and explicit NULL
    // on opposite sides of the first rank checkpoint.
    let rows = rows_crossing_column_rank_boundaries(260);
    let mut builder = SplitColumnsBlockBuilder::new();
    let mut previous_estimate = 0;

    for (index, (key, value)) in rows.iter().enumerate() {
        builder.add_entry(key, Value::decode(value), None);
        let mut body = Vec::new();
        builder.finish_into(&mut body).unwrap();
        assert_eq!(
            builder.uncompressed_size(),
            body.len(),
            "wrong projected body size after {} rows",
            index + 1,
        );
        assert!(builder.estimated_size() >= body.len());
        assert!(builder.estimated_size() >= previous_estimate);
        previous_estimate = builder.estimated_size();
        if matches!(
            index + 1,
            1 | 2 | 16 | 17 | 63 | 64 | 65 | 127 | 128 | 129 | 255 | 256 | 260
        ) {
            assert_round_trip(&body, &rows[..=index]);
        }
    }
}

#[test]
fn split_hybrid_id_deltas_cross_varint_widths() {
    // The first row crosses the packed row-tag ULEB boundaries at deltas
    // 63/64 and 8191/8192. The repeated columns below cross the directory's
    // plain ID-delta boundaries at 127/128 and 16383/16384.
    let boundary_ids = [63_i64, 127, 8318, 16510];
    let first = encode_row(
        boundary_ids
            .iter()
            .copied()
            .map(|id| Column::new(id, ScalarValue::Bytes(Some(mixed_column_value(0, id, 8)))))
            .collect(),
    );
    let mut rows = vec![(encode_row_key(312, 1), encoded_value(0, &[], 1, &first))];
    let repeated_ids = [1_i64, 128, 256, 16639, 33023];
    for row in 1..280usize {
        let mut columns = repeated_ids
            .iter()
            .copied()
            .map(|id| {
                Column::new(
                    id,
                    ScalarValue::Bytes(Some(vec![b'R' + (id % 5) as u8; 96])),
                )
            })
            .collect::<Vec<_>>();
        let sparse_id = 40000 + row as i64;
        columns.push(Column::new(
            sparse_id,
            ScalarValue::Bytes(Some(mixed_column_value(row, sparse_id, 8))),
        ));
        let value = encode_row(columns);
        rows.push((
            encode_row_key(312, row as i64 + 1),
            encoded_value(0, &[], row as u64 + 1, &value),
        ));
    }

    let selected = repeated_ids.map(|id| id as u32);
    let block = build_block_with_implicit_columns(&rows, &selected);
    let (column_count, row_end_width) = hybrid_layout(&block);
    assert_eq!(column_count, repeated_ids.len());
    assert!(row_end_width > 0);
    assert_round_trip(&block, &rows);
}

#[test]
fn split_sstable_point_get_encodes_selected_records_exactly() {
    let dictionary_values = dictionary_friendly_values();
    let blob_ref = BlobRef::new(13, 21, 34, 55);
    let mut blob_bytes = [0u8; BLOB_REF_WIRE_LEN];
    blob_ref.serialize(&mut blob_bytes);

    // Keep every fixture in one physical block so the selected encodings can
    // be asserted independently of block-rotation policy.
    let mut rows = Vec::new();
    for index in 0..dictionary_values.len() {
        let mut columns = vec![Column::new(
            1,
            ScalarValue::Bytes(Some(dictionary_values[index].clone())),
        )];
        if index == 63 {
            columns.push(Column::new(2, ScalarValue::Bytes(None)));
        } else if index != 64 {
            columns.push(Column::new(
                2,
                ScalarValue::Bytes(Some(vec![index as u8; 3 + index % 5])),
            ));
        }
        columns.push(Column::new(
            3,
            ScalarValue::Bytes(Some(vec![(index % 251) as u8; 600 + index % 7])),
        ));
        columns.push(Column::new(
            4,
            ScalarValue::Bytes(Some(
                (0..8)
                    .map(|byte| (index.wrapping_mul(17) + byte * 29 + 8) as u8)
                    .collect(),
            )),
        ));
        columns.push(Column::new(
            5,
            ScalarValue::Bytes(Some(b"constant".to_vec())),
        ));
        columns.push(Column::new(6, ScalarValue::Bytes(None)));
        rows.push((
            encode_row_key(201, index as i64 + 1),
            encoded_value(
                0,
                if index.is_multiple_of(2) { b"m" } else { b"" },
                index as u64 + 100,
                &encode_row(columns),
            ),
        ));
    }

    let row_v1 = encode_row_v1_value(1, b"legacy-row");
    rows.push((
        encode_row_key(202, 1),
        encoded_value(0, b"raw", 50, &row_v1),
    ));
    rows.push((
        encode_row_key(202, 2),
        encoded_value(0, b"raw", 49, b"opaque-raw-value"),
    ));
    rows.push((
        encode_row_key(202, 3),
        encoded_value(BIT_DELETE, b"deleted", 48, &[]),
    ));
    rows.push((
        encode_row_key(202, 4),
        encoded_value(BIT_BLOB_REF, b"blob", 47, &blob_bytes),
    ));

    let dense_body = build_block(&rows[..dictionary_values.len()]);
    assert_eq!(
        column_value_encodings(&dense_body),
        vec![
            RowV2ColumnValueEncoding::Dictionary,
            RowV2ColumnValueEncoding::Offset16,
            RowV2ColumnValueEncoding::Offset32,
            RowV2ColumnValueEncoding::FixedWidth,
            RowV2ColumnValueEncoding::Constant,
            RowV2ColumnValueEncoding::NoValues,
        ]
    );
    let dense_view = SplitColumnsBlockView::open(Bytes::from(dense_body)).unwrap();
    assert_eq!(
        dense_view.row_entry(0).unwrap().kind,
        RecordKind::RowV2Columns
    );
    let body = build_block(&rows);
    assert_eq!(body[HEADER_BLOCK_MODE_OFFSET], BlockMode::Raw as u8);
    let view = SplitColumnsBlockView::open(Bytes::from(body)).unwrap();
    assert_eq!(view.row_entry(0).unwrap().kind, RecordKind::RawValue);
    assert_eq!(
        view.row_entry(dictionary_values.len()).unwrap().kind,
        RecordKind::RawValue
    );
    assert_eq!(
        view.row_entry(dictionary_values.len() + 2).unwrap().kind,
        RecordKind::Tombstone
    );
    assert_eq!(
        view.row_entry(dictionary_values.len() + 3).unwrap().kind,
        RecordKind::BlobRef
    );

    let table = open_in_memory_sst(
        105,
        build_split_sst_bytes(105, 2 * 1024 * 1024, ChecksumType::Crc32c, &rows),
    );
    for index in [0, 62, 63, 64, 127, 128, 190, 191] {
        assert_split_point_get(&table, &rows[index].0, u64::MAX, &rows[index].1);
    }
    for index in dictionary_values.len()..rows.len() {
        assert_split_point_get(&table, &rows[index].0, u64::MAX, &rows[index].1);
    }

    let missing_key = encode_row_key(202, 5);
    let mut owner = b"point-get-miss-must-not-be-decoded".to_vec();
    let missing = table
        .get(
            InnerKey::from_inner_buf(&missing_key),
            u64::MAX,
            farmhash::fingerprint64(&missing_key),
            &mut owner,
            1,
        )
        .unwrap();
    assert!(missing.is_empty());
}

#[test]
fn split_sstable_point_get_handles_block_boundaries_and_misses() {
    let rows = (0..96)
        .map(|index| {
            let key = encode_row_key(205, index * 2 + 2);
            let value = encoded_value(
                0,
                &[index as u8],
                9,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![index as u8; 48])),
                )]),
            );
            (key, value)
        })
        .collect::<Vec<_>>();
    let table = open_in_memory_sst(
        108,
        build_split_sst_bytes(108, 512, ChecksumType::Crc32c, &rows),
    );
    let index = table.try_load_index(false).unwrap();
    assert!(index.num_blocks() >= 3, "fixture must span several blocks");

    for (key, expected) in &rows {
        assert_split_point_get(&table, key, u64::MAX, expected);
    }

    let mut reverse = table.new_iterator(true, false);
    reverse.rewind().unwrap();
    for (key, encoded) in rows.iter().rev() {
        assert!(reverse.valid());
        assert_eq!(&*reverse.key(), key.as_slice());
        let expected = Value::decode(encoded);
        let actual = reverse.value();
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.user_meta(), expected.user_meta());
        assert_eq!(actual.get_value(), expected.get_value());
        reverse.next_all_version().unwrap();
    }
    assert!(!reverse.valid());

    let mut missing_keys = vec![encode_row_key(205, 1), encode_row_key(205, 193)];
    missing_keys.extend((0..95).map(|index| encode_row_key(205, index * 2 + 3)));
    for key in missing_keys {
        let mut owner = b"unchanged-on-exact-get-miss".to_vec();
        let missing = table
            .get(
                InnerKey::from_inner_buf(&key),
                u64::MAX,
                farmhash::fingerprint64(&key),
                &mut owner,
                1,
            )
            .unwrap();
        assert!(missing.is_empty());
        assert_eq!(owner, b"unchanged-on-exact-get-miss");
    }
}

#[test]
fn split_sstable_round_trips_compressed_blocks() {
    let rows = (0..96)
        .map(|index| {
            let key = encode_row_key(206, index + 1);
            let value = encoded_value(
                0,
                &[index as u8],
                index as u64 + 1,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![index as u8; 96])),
                )]),
            );
            (key, value)
        })
        .collect::<Vec<_>>();
    let expected_rows = rows
        .iter()
        .map(|(key, encoded)| {
            let value = Value::decode(encoded);
            (key.clone(), value.version, value.get_value().to_vec())
        })
        .collect::<Vec<_>>();

    for (file_id, compression_type, compression_level) in
        [(109, LZ4_COMPRESSION, 0), (110, ZSTD_COMPRESSION, 3)]
    {
        let table = open_in_memory_sst(
            file_id,
            build_split_sst_bytes_with_compression(
                file_id,
                512,
                compression_type,
                compression_level,
                ChecksumType::Crc32c,
                &rows,
            ),
        );
        assert!(
            table.try_load_index(false).unwrap().num_blocks() >= 3,
            "fixture must span several blocks"
        );
        for (key, expected) in &rows {
            assert_split_point_get(&table, key, u64::MAX, expected);
        }
        assert_eq!(collect_sst_rows(&table), expected_rows);
    }
}

#[test]
fn split_sstable_point_get_selects_old_versions_across_blocks() {
    let mut rows = Vec::new();
    let mut expected = Vec::new();
    for index in 0..48 {
        let key = encode_row_key(206, index + 1);
        let values = [9u64, 7, 3].map(|version| {
            encoded_value(
                0,
                &[version as u8],
                version,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![index as u8; 48])),
                )]),
            )
        });
        rows.extend(values.iter().cloned().map(|value| (key.clone(), value)));
        expected.push((key, values));
    }
    let table = open_in_memory_sst(
        109,
        build_split_sst_bytes(109, 512, ChecksumType::Crc32c, &rows),
    );
    assert!(
        table.try_load_old_index(false).unwrap().num_blocks() >= 3,
        "fixture must span several old-version blocks"
    );

    for (key, values) in expected {
        let mut values = values;
        values[0][0] |= BIT_HAS_OLD_VERSION;
        for (read_version, expected_index) in
            [(u64::MAX, 0usize), (9, 0), (8, 1), (7, 1), (4, 2), (3, 2)]
        {
            assert_split_point_get(&table, &key, read_version, &values[expected_index]);
        }
        let mut owner = b"unchanged-before-oldest-version".to_vec();
        let missing = table
            .get(
                InnerKey::from_inner_buf(&key),
                2,
                farmhash::fingerprint64(&key),
                &mut owner,
                1,
            )
            .unwrap();
        assert!(missing.is_empty());
        assert_eq!(owner, b"unchanged-before-oldest-version");
    }
}

#[test]
fn split_sstable_point_get_selects_old_versions_across_key_strides() {
    let key = encode_row_key(207, 1);
    let values = (1..=130u64)
        .rev()
        .map(|version| {
            encoded_value(
                0,
                &[version as u8],
                version,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![version as u8; 8])),
                )]),
            )
        })
        .collect::<Vec<_>>();
    let rows = values
        .iter()
        .cloned()
        .map(|value| (key.clone(), value))
        .collect::<Vec<_>>();
    let table = open_in_memory_sst(
        119,
        build_split_sst_bytes(119, 512, ChecksumType::Crc32c, &rows),
    );
    assert_eq!(
        table.try_load_old_index(false).unwrap().num_blocks(),
        1,
        "one key's versions must stay in one old-version block"
    );

    let mut newest = values[0].clone();
    newest[0] |= BIT_HAS_OLD_VERSION;
    assert_split_point_get(&table, &key, u64::MAX, &newest);
    for version in [129u64, 66, 65, 2, 1] {
        let index = (130 - version) as usize;
        assert_split_point_get(&table, &key, version, &values[index]);
    }
}

#[test]
fn split_hybrid_old_version_block_returns_exact_row_v2_values() {
    let key = encode_row_key(313, 1);
    let values = rows_with_repeated_and_random_columns(192)
        .iter()
        .enumerate()
        .map(|(index, (_, encoded))| {
            encoded_value(
                0,
                &[],
                (192 - index) as u64,
                Value::decode(encoded).get_value(),
            )
        })
        .collect::<Vec<_>>();
    let rows = values
        .iter()
        .map(|value| (key.clone(), value.clone()))
        .collect::<Vec<_>>();
    let table = build_split_sst(127, &rows);

    let old_index = table.try_load_old_index(false).unwrap();
    assert_eq!(old_index.num_blocks(), 1);
    let mut block_buf = Vec::new();
    let mut decryption_buf = Vec::new();
    let old_block = table
        .load_old_block(&old_index, 0, &mut block_buf, &mut decryption_buf, false)
        .unwrap();
    assert_eq!(old_block[HEADER_BLOCK_MODE_OFFSET], BlockMode::Hybrid as u8);
    assert_eq!(old_block[HEADER_KEY_END_WIDTH_OFFSET], 0);
    assert_eq!(
        LittleEndian::read_u32(&old_block[HEADER_KEY_SUFFIXES_OFFSET..]),
        LittleEndian::read_u32(&old_block[HEADER_OLD_VERSIONS_OFFSET..]),
    );

    let mut old_iter = open_block_iterator(old_block);
    old_iter.seek_to_first();
    for encoded in values.iter().skip(1) {
        let expected = Value::decode(encoded);
        assert_eq!(old_iter.value_version(), expected.version);
        assert_eq!(old_iter.value_meta(), expected.meta);
        assert_eq!(old_iter.value_len(), expected.value_len());
        assert_eq!(old_iter.materialization_counts(), (0, 0));
        old_iter.next();
    }
    assert!(matches!(old_iter.error(), Some(crate::table::Error::Eof)));
    old_iter.seek_to_first();
    while old_iter.value_version() > 128 {
        old_iter.next();
    }
    assert_eq!(old_iter.materialization_counts(), (0, 0));
    assert_eq!(
        old_iter.value().get_value(),
        Value::decode(&values[192 - 128]).get_value()
    );
    assert_eq!(old_iter.materialization_counts(), (1, 1));

    let mut newest = values[0].clone();
    newest[0] |= BIT_HAS_OLD_VERSION;
    assert_split_point_get(&table, &key, u64::MAX, &newest);
    for version in [191u64, 129, 128, 127, 65, 64, 63, 1] {
        assert_split_point_get(&table, &key, version, &values[(192 - version) as usize]);
    }
}

#[test]
fn split_sstable_point_get_fails_stop_on_corrupt_column_directory() {
    let key = encode_row_key(204, 1);
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(vec![b'x'; 64])),
    )]);
    let rows = (1..=64)
        .map(|handle| {
            (
                encode_row_key(204, handle),
                encoded_value(0, b"meta", 9, &row),
            )
        })
        .collect::<Vec<_>>();
    let mut bytes = build_split_sst_bytes(107, 64 * 1024, ChecksumType::None, rows.as_slice());

    // The four-byte block checksum precedes the Split body. Corrupt only the
    // selected column descriptor: the SST, block header, index, and seek key
    // remain valid, so failure occurs while the block directory is opened.
    let body_start = 4;
    assert_eq!(
        &bytes[body_start + HEADER_MAGIC_OFFSET
            ..body_start + HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()],
        SPLIT_COLUMNS_BLOCK_MAGIC
    );
    assert_column_only_hybrid(&bytes[body_start..]);
    let column_directory =
        LittleEndian::read_u32(&bytes[body_start + HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let column_id = body_start + column_directory;
    assert_eq!(bytes[column_id], 1, "fixture column id must use one byte");
    bytes[column_id + 1] |= 0x82; // Reserved state code.

    let table = SsTable::new(
        std::sync::Arc::new(InMemFile::new(107, bytes.into())),
        super::BlockCache::None,
        EncryptionState::Disabled,
    )
    .unwrap();
    let mut owner = Vec::new();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        table.get(
            InnerKey::from_inner_buf(&key),
            u64::MAX,
            farmhash::fingerprint64(&key),
            &mut owner,
            1,
        )
    }));
    result.expect_err("corrupt column directory was treated as a miss");
}

#[test]
fn split_sstable_point_get_columnized_rows_have_no_raw_length_slot() {
    let rows = rows_with_constant_column(64);
    let key = rows[0].0.clone();
    let bytes = build_split_sst_bytes(108, 64 * 1024, ChecksumType::None, &rows);
    let body = &bytes[4..];
    assert_column_only_hybrid(body);
    let (_, raw_count, raw_offset_width) = raw_value_offset_layout(body, rows.len());
    assert_eq!(raw_count, 0);
    assert!(matches!(raw_offset_width, 2 | 4));
    let raw_values_offset = LittleEndian::read_u32(&body[HEADER_RAW_VALUES_OFFSET..]) as usize;
    let blob_refs_offset = LittleEndian::read_u32(&body[HEADER_BLOB_REFS_OFFSET..]) as usize;
    assert_eq!(raw_values_offset, blob_refs_offset);

    let table = open_in_memory_sst(108, bytes);
    let mut owner = Vec::new();
    let value = table
        .get(
            InnerKey::from_inner_buf(&key),
            u64::MAX,
            farmhash::fingerprint64(&key),
            &mut owner,
            1,
        )
        .unwrap();
    assert_eq!(value.get_value(), Value::decode(&rows[0].1).get_value());
}

#[test]
fn split_sstable_point_get_validates_raw_value_before_allocation() {
    let key = encode_row_key(204, 3);
    let raw = vec![b'x'; 1024];
    let rows = vec![(key.clone(), encoded_value(0, &[], 11, &raw))];
    let mut bytes = build_split_sst_bytes(121, 128 * 1024, ChecksumType::None, &rows);

    let body = &mut bytes[4..];
    let (offset_start, raw_count, offset_width) = raw_value_offset_layout(body, rows.len());
    assert_eq!(raw_count, 1);
    assert_eq!(offset_width, 2);
    for byte in &mut body[offset_start..offset_start + offset_width] {
        *byte = u8::MAX;
    }
    SplitColumnsBlockView::open(Bytes::copy_from_slice(body)).unwrap_err();
}

#[test]
fn split_sstable_outer_checksum_covers_rank_checkpoint() {
    let rows = (0..66)
        .map(|index| {
            (
                encode_row_key(207, index as i64 + 1),
                encoded_value(
                    0,
                    &[],
                    index as u64 + 1,
                    format!("raw-{index:03}").as_bytes(),
                ),
            )
        })
        .collect::<Vec<_>>();
    let mut bytes = build_split_sst_bytes(121, 64 * 1024, ChecksumType::Crc32c, &rows);
    let checkpoint = row_rank_checkpoint(&bytes[4..], rows.len(), 1);
    bytes[4 + checkpoint] ^= 1;

    let table = open_in_memory_sst(121, bytes);
    let key = &rows[RANK_CHECKPOINT_STRIDE].0;
    let mut owner = Vec::new();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        table.get(
            InnerKey::from_inner_buf(key),
            u64::MAX,
            farmhash::fingerprint64(key),
            &mut owner,
            1,
        )
    }));
    result.expect_err("corrupt rank bypassed the block checksum");
}

#[test]
fn split_does_not_validate_unselected_later_rank_checkpoints_without_checksum() {
    let rows = (0..66usize)
        .map(|index| {
            let value = if index == 65 {
                encoded_value(0, &[], index as u64 + 1, b"raw-value")
            } else {
                encoded_value(
                    0,
                    &[],
                    index as u64 + 1,
                    &encode_row(vec![Column::new(
                        1,
                        ScalarValue::Bytes(Some((index as u64).to_le_bytes().to_vec())),
                    )]),
                )
            };
            (encode_row_key(209, index as i64 + 1), value)
        })
        .collect::<Vec<_>>();
    let mut bytes = build_split_sst_bytes(123, 64 * 1024, ChecksumType::None, &rows);
    let row_checkpoint = row_rank_checkpoint(&bytes[4..], rows.len(), 1);
    let column_checkpoint = first_column_rank_checkpoint(&bytes[4..], 1, 65);
    let body = &mut bytes[4..];
    assert_eq!(LittleEndian::read_u32(&body[row_checkpoint..]), 0);
    assert_eq!(LittleEndian::read_u16(&body[column_checkpoint..]), 64);

    // Neither checkpoint is selected while reading row zero. Corrupting both
    // must not turn block open or that unrelated point get into a full scan.
    LittleEndian::write_u32(&mut body[row_checkpoint..], u32::MAX);
    LittleEndian::write_u16(&mut body[column_checkpoint..], u16::MAX);

    let table = open_in_memory_sst(123, bytes);
    assert_split_point_get(&table, &rows[0].0, u64::MAX, &rows[0].1);
}

fn assert_out_of_range_row_rank_checkpoint_fails(
    file_id: u64,
    row_count: usize,
    checkpoint: usize,
) {
    let target_row = checkpoint * RANK_CHECKPOINT_STRIDE;
    assert!(target_row < row_count);
    let rows = (0..row_count)
        .map(|index| {
            (
                encode_row_key(207, index as i64 + 1),
                encoded_value(
                    0,
                    &[],
                    index as u64 + 1,
                    format!("raw-{index:03}").as_bytes(),
                ),
            )
        })
        .collect::<Vec<_>>();
    let mut bytes = build_split_sst_bytes(file_id, 64 * 1024, ChecksumType::None, &rows);
    let offset = row_rank_checkpoint(&bytes[4..], rows.len(), checkpoint);
    let body = &mut bytes[4..];
    let stored = LittleEndian::read_u32(&body[offset..]);
    assert_eq!(
        stored,
        u32::try_from(checkpoint * RANK_CHECKPOINT_STRIDE).unwrap()
    );
    LittleEndian::write_u32(&mut body[offset..], u32::MAX);

    let table = open_in_memory_sst(file_id, bytes);
    let key = &rows[target_row].0;
    let mut owner = Vec::new();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        table.get(
            InnerKey::from_inner_buf(key),
            u64::MAX,
            farmhash::fingerprint64(key),
            &mut owner,
            1,
        )
    }));
    result.expect_err("out-of-range row rank checkpoint was accepted");
}

#[test]
fn split_sstable_point_get_rejects_out_of_range_row_rank_checkpoint() {
    assert_out_of_range_row_rank_checkpoint_fails(111, 66, 0);
    assert_out_of_range_row_rank_checkpoint_fails(112, 66, 1);
}

fn assert_invalid_column_rank_checkpoint_fails(
    file_id: u64,
    row_count: usize,
    checkpoint: usize,
    corrupted_rank: u16,
) {
    let target_row = checkpoint * RANK_CHECKPOINT_STRIDE;
    assert!(target_row < row_count);
    let rows = (0..row_count)
        .map(|index| {
            let value = if index == 0 {
                ScalarValue::Bytes(None)
            } else {
                ScalarValue::Bytes(Some((index as u64).to_le_bytes().to_vec()))
            };
            (
                encode_row_key(208, index as i64 + 1),
                encoded_value(
                    0,
                    &[],
                    index as u64 + 1,
                    &encode_row(vec![Column::new(1, value)]),
                ),
            )
        })
        .collect::<Vec<_>>();
    let mut bytes = build_split_sst_bytes(file_id, 64 * 1024, ChecksumType::None, &rows);
    let offset = first_column_rank_checkpoint(&bytes[4..], checkpoint, row_count - 1);
    let body = &mut bytes[4..];
    let stored = LittleEndian::read_u16(&body[offset..]);
    let expected = checkpoint * RANK_CHECKPOINT_STRIDE - 1;
    assert_eq!(stored, u16::try_from(expected).unwrap());
    LittleEndian::write_u16(&mut body[offset..], corrupted_rank);

    let table = open_in_memory_sst(file_id, bytes);
    let key = &rows[target_row].0;
    let mut owner = Vec::new();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        table.get(
            InnerKey::from_inner_buf(key),
            u64::MAX,
            farmhash::fingerprint64(key),
            &mut owner,
            1,
        )
    }));
    result.expect_err("invalid column rank checkpoint was accepted");
}

#[test]
fn split_sstable_point_get_rejects_invalid_column_rank_checkpoint_bounds() {
    assert_invalid_column_rank_checkpoint_fails(114, 66, 1, u16::MAX);
}

#[test]
fn split_validates_only_the_selected_bitmap_rank_without_checksum() {
    let rows = (0..65usize)
        .map(|index| {
            let columns = if index < 64 {
                vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some((index as u64).to_le_bytes().to_vec())),
                )]
            } else {
                Vec::new()
            };
            (
                encode_row_key(208, index as i64 + 1),
                encoded_value(0, &[], index as u64 + 1, &encode_row(columns)),
            )
        })
        .collect::<Vec<_>>();
    let mut block = build_block(&rows);
    let layout = first_column_bitmap_layout(&block, 64);
    assert_eq!(layout.bitmap_bytes, 9);

    // Claim that the absent final row owns a value without changing the
    // directory count or payload. The outer block checksum normally owns this
    // corruption. Without one, reading an unrelated row follows Block V1's
    // lazy validation semantics, while selecting the corrupt row still fails
    // its local rank bounds check.
    block[layout.state_start + 8] |= 1;
    let mut iter = open_block_iterator(Bytes::from(block));
    iter.seek_to_first();
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[0].1).get_value()
    );

    iter.seek(InnerKey::from_inner_buf(&rows[64].0));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| iter.value()));
    result.expect_err("selected out-of-range column rank was accepted");
}

#[test]
fn split_round_trips_columnized_rows_and_hot_metadata() {
    let rows: Vec<_> = (0..96)
        .map(|index| {
            let key = encode_row_key(80, index as i64 + 1);
            let row = encode_row(vec![
                Column::new(1, ScalarValue::Bytes(Some(vec![b'a'; 48]))),
                Column::new(
                    7,
                    if index % 3 == 0 {
                        ScalarValue::Bytes(None)
                    } else {
                        ScalarValue::Bytes(Some(vec![(index % 8) as u8; 96]))
                    },
                ),
                Column::new(19, ScalarValue::Bytes(Some(vec![b'z'; 40]))),
            ]);
            (
                key,
                encoded_value(0, &[index as u8], 100 + index as u64, &row),
            )
        })
        .collect();
    let block = build_block(&rows);
    assert_round_trip(&block, &rows);

    let view = SplitColumnsBlockView::open(Bytes::from(block.clone())).unwrap();
    let entry = view.row_entry(65).unwrap();
    assert_eq!(entry.version, 165);
    assert_eq!(entry.kind, RecordKind::RowV2Columns);
    assert_eq!(view.user_meta_for_entry(entry).unwrap(), &[65]);
}

#[test]
fn split_round_trips_byte_plane_boundaries() {
    const BOUNDARIES: [usize; 7] = [0, 62, 63, 64, 126, 127, 128];
    let rows: Vec<_> = (0..129usize)
        .map(|index| {
            let key = encode_row_key(78, index as i64 + 1);
            let bytes = [3usize, 5, 8]
                .iter()
                .copied()
                .enumerate()
                .map(|(column, width)| {
                    Column::new(
                        column as i64 + 1,
                        ScalarValue::Bytes(Some(
                            (0..width)
                                .map(|byte| (index.wrapping_mul(17) + byte * 29 + width) as u8)
                                .collect(),
                        )),
                    )
                })
                .collect();
            (
                key,
                encoded_value(0, &[], 10_000 + index as u64 * 257, &encode_row(bytes)),
            )
        })
        .collect();
    let block = build_block(&rows);
    assert_eq!(
        &block[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()],
        SPLIT_COLUMNS_BLOCK_MAGIC
    );
    assert_eq!(
        column_value_encodings(&block),
        vec![
            RowV2ColumnValueEncoding::FixedWidth,
            RowV2ColumnValueEncoding::FixedWidth,
            RowV2ColumnValueEncoding::FixedWidth,
        ]
    );
    assert_round_trip(&block, &rows);

    let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&block)).unwrap();
    let mut iter = open_block_iterator(Bytes::from(block));
    for ordinal in BOUNDARIES {
        let expected = Value::decode(&rows[ordinal].1);
        let entry = view.row_entry(ordinal).unwrap();
        assert_eq!(entry.version, expected.version);
        assert_eq!(entry.kind, RecordKind::RowV2Columns);
        iter.seek(InnerKey::from_inner_buf(&rows[ordinal].0));
        assert!(
            iter.error().is_none(),
            "ordinal {ordinal}: {:?}",
            iter.error()
        );
        assert!(iter.key_equals(InnerKey::from_inner_buf(&rows[ordinal].0)));
        assert_eq!(iter.value().version, expected.version);
        assert_eq!(iter.value().get_value(), expected.get_value());
    }

    for ordinal in [0usize, 62, 63, 64, 126, 127] {
        let mut missing = rows[ordinal].0.clone();
        missing.push(u8::MAX);
        iter.seek(InnerKey::from_inner_buf(&missing));
        assert!(iter.error().is_none(), "ordinal {}", ordinal);
        assert!(iter.key_equals(InnerKey::from_inner_buf(&rows[ordinal + 1].0)));
    }
}

#[test]
fn split_scans_and_seeks_across_rank_boundaries() {
    let rows: Vec<_> = (0..67usize)
        .map(|index| {
            let mut columns = vec![Column::new(
                1,
                ScalarValue::Bytes(Some(vec![index as u8; 3 + index % 3])),
            )];
            if !index.is_multiple_of(3) {
                columns.push(Column::new(
                    7,
                    if index.is_multiple_of(2) {
                        ScalarValue::Bytes(None)
                    } else {
                        ScalarValue::Bytes(Some(vec![b'x'; 17 + index % 5]))
                    },
                ));
            }
            (
                encode_row_key(81, index as i64 + 1),
                encoded_value(0, &[], index as u64 + 1, &encode_row(columns)),
            )
        })
        .collect();
    let block = build_block(&rows);
    let mut iter = open_block_iterator(Bytes::from(block));

    iter.seek_to_first();
    for (index, (_, encoded)) in rows.iter().enumerate() {
        assert_eq!(
            iter.value().get_value(),
            Value::decode(encoded).get_value(),
            "row {index}"
        );
        iter.next();
    }

    iter.seek(InnerKey::from_inner_buf(&rows[63].0));
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[63].1).get_value()
    );

    iter.seek(InnerKey::from_inner_buf(&rows[64].0));
    iter.next();
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[65].1).get_value()
    );

    // Skipping a value must make the forward column cursor ineligible for the
    // later row instead of applying the skipped row's rank and offset state.
    iter.seek(InnerKey::from_inner_buf(&rows[62].0));
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[62].1).get_value()
    );
    iter.next();
    iter.next();
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[64].1).get_value()
    );
}

#[test]
fn split_cells_prepare_variable_layouts_only_for_requested_values() {
    let rows = (0..130usize)
        .map(|row| {
            let mut columns = Vec::new();
            if row != 0 {
                columns.push(Column::new(
                    1,
                    ScalarValue::Bytes((row != 1).then(|| vec![row as u8; 12 + row % 7])),
                ));
            }
            if row != 1 {
                columns.push(Column::new(
                    2,
                    ScalarValue::Bytes((row != 0).then(|| vec![row as u8; 600 + row % 7])),
                ));
            }
            columns.push(Column::new(
                3,
                ScalarValue::Bytes(Some(vec![row as u8; 20])),
            ));
            (
                encode_row_key(318, row as i64),
                encoded_value(0, &[], 1, &encode_row(columns)),
            )
        })
        .collect::<Vec<_>>();
    let body = build_block(&rows);
    assert_eq!(
        column_value_encodings(&body),
        vec![
            RowV2ColumnValueEncoding::Offset16,
            RowV2ColumnValueEncoding::Offset32,
            RowV2ColumnValueEncoding::FixedWidth,
        ]
    );
    let mut iter = open_block_iterator(Bytes::from(body));
    iter.seek_to_first();
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[0].1).get_value()
    );
    assert_eq!(iter.view_owner_count(), 1);

    let mut scratch = Vec::new();
    for (missing, null) in [(1, 2), (2, 1)] {
        let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
            panic!("columnized row must retain its column backing");
        };
        assert_eq!(row.cell(missing, &mut scratch).unwrap(), RowCell::Missing);
        assert_eq!(row.cell(null, &mut scratch).unwrap(), RowCell::Null);
        assert!(matches!(
            row.cell(3, &mut scratch).unwrap(),
            RowCell::Value(_)
        ));
        assert_eq!(iter.variable_value_preparations(), 0);
        iter.next();
    }

    iter.seek(InnerKey::from_inner_buf(&rows[65].0));
    let value = iter.row_value(0).unwrap().value;
    let RowValue::Columns(row) = &value else {
        panic!("columnized row must retain its column backing");
    };
    iter.prev();
    let previous = iter.row_value(0).unwrap().value;
    let RowValue::Columns(previous_row) = &previous else {
        panic!("columnized row must retain its column backing");
    };
    for (selected, id) in [(row, 1), (previous_row, 1), (previous_row, 2)] {
        assert!(matches!(
            selected.cell(id, &mut scratch).unwrap(),
            RowCell::Value(_)
        ));
    }
    assert_eq!(iter.variable_value_preparations(), 3);
    drop(iter);
    assert!(matches!(
        row.cell(2, &mut scratch).unwrap(),
        RowCell::Value(_)
    ));
    assert_eq!(
        value.try_into_bytes().unwrap(),
        Value::decode(&rows[65].1).get_value()
    );
    assert_eq!(
        previous.try_into_bytes().unwrap(),
        Value::decode(&rows[64].1).get_value()
    );
}

#[test]
fn split_cells_match_retained_rows_in_reverse_order() {
    let rows = rows_with_implicit_and_inline_columns();
    let body = build_block_with_implicit_columns(&rows, &[2, 5, 1000]);
    assert_eq!(
        hybrid_column_value_encodings(&body),
        vec![
            RowV2ColumnValueEncoding::FixedWidth,
            RowV2ColumnValueEncoding::Offset16,
            RowV2ColumnValueEncoding::FixedWidth,
        ]
    );
    let mut iter = open_block_iterator(Bytes::from(body));
    iter.seek_to_first();
    let mut retained = Vec::new();
    for _ in &rows {
        let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
            panic!("columnized row must retain field access");
        };
        retained.push(row);
        iter.next();
    }
    assert_eq!(iter.column_lookup_counts(), (0, 0));
    let mut scratch = Vec::new();
    assert_eq!(
        retained[63].cell(5, &mut scratch).unwrap(),
        RowCell::Missing
    );
    assert_eq!(retained[64].cell(5, &mut scratch).unwrap(), RowCell::Null);
    assert_eq!(iter.column_lookup_counts(), (2, 0));
    for id in [5, 2, 1000, 4] {
        for (row, (_, encoded)) in retained.iter().zip(&rows).rev() {
            let expected = Value::decode(encoded);
            let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
            let expected_cell = if let Some(value) = expected_row.get(id).unwrap() {
                RowCell::Value(value)
            } else if expected_row.search_in_null_ids(id) {
                RowCell::Null
            } else {
                RowCell::Missing
            };
            assert_eq!(row.cell(id, &mut scratch).unwrap(), expected_cell);
        }
    }
    assert_eq!(iter.materialization_counts(), (0, 0));
}

#[test]
fn split_rows_share_block_identity_and_preserve_inline_fallback() {
    let rows = rows_with_implicit_and_inline_columns();
    let mut blocks = Vec::new();
    for selected in [&[][..], &[5][..], &[2, 5, 1000][..]] {
        let mut iter = open_block_iterator(Bytes::from(build_block_with_implicit_columns(
            &rows, selected,
        )));
        let mut retained = Vec::new();
        for index in [0, 63, 64] {
            iter.seek(InnerKey::from_inner_buf(&rows[index].0));
            let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
                panic!("Hybrid row must retain field access");
            };
            row.set_requested_columns(&RequestedColumns::new(vec![2, 5]));
            retained.push((index, row));
        }
        assert_eq!(iter.materialization_counts(), (0, 0));
        drop(iter);
        assert!(
            retained
                .iter()
                .all(|(_, row)| retained[0].1.shares_source(row))
        );
        let mut scratch = Vec::new();
        for id in [5, 2, 1000, 4] {
            for (index, row) in &retained {
                let value = Value::decode(&rows[*index].1);
                let expected = RowSlice::from_bytes(value.get_value()).unwrap();
                let expected = if let Some(value) = expected.get(id).unwrap() {
                    RowCell::Value(value)
                } else if expected.search_in_null_ids(id) {
                    RowCell::Null
                } else {
                    RowCell::Missing
                };
                assert_eq!(row.cell(id, &mut scratch).unwrap(), expected);
            }
        }
        blocks.push(retained);
    }

    let mut scratch = Vec::new();
    for index in 0..blocks.len() - 1 {
        let first = &blocks[index][0].1;
        let other = &blocks[index + 1][0].1;
        assert!(!first.shares_source(other));
        assert_eq!(
            first.cell(5, &mut scratch).unwrap(),
            other.cell(5, &mut Vec::new()).unwrap()
        );
    }
}

#[test]
fn split_row_views_share_lookup_state_safely_across_threads_and_blocks() {
    let rows = rows_with_implicit_and_inline_columns();
    let mut retained_blocks = Vec::new();
    for selected in [&[5][..], &[2, 1000][..]] {
        let body = build_block_with_implicit_columns(&rows, selected);
        let mut iter = open_block_iterator(Bytes::from(body));
        iter.seek_to_first();
        let mut retained = Vec::new();
        for _ in &rows {
            let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
                panic!("mixed Hybrid row must retain field access");
            };
            retained.push(row);
            iter.next();
        }
        assert_eq!(iter.column_lookup_counts(), (0, 0));
        retained_blocks.push(retained);
    }

    // The same ID is column-owned in one block and inline in the other. All
    // workers share the retained views after their iterators have been dropped,
    // racing different hints against full and projected index initialization.
    let barrier = std::sync::Barrier::new(4);
    std::thread::scope(|scope| {
        for worker in 0..4usize {
            let rows = &rows;
            let retained_blocks = &retained_blocks;
            let barrier = &barrier;
            scope.spawn(move || {
                let mut scratch = Vec::new();
                let requested = RequestedColumns::new(if worker.is_multiple_of(2) {
                    vec![2, 4]
                } else {
                    vec![1000]
                });
                barrier.wait();
                for pass in 0..8 {
                    for index in 0..rows.len() {
                        let index = (index * 37 + worker + pass) % rows.len();
                        let expected = Value::decode(&rows[index].1);
                        let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
                        for slot in 0..4 {
                            let id = [2, 5, 1000, 4][(slot + worker + pass) % 4];
                            let expected_cell = if let Some(value) = expected_row.get(id).unwrap() {
                                RowCell::Value(value)
                            } else if expected_row.search_in_null_ids(id) {
                                RowCell::Null
                            } else {
                                RowCell::Missing
                            };
                            for block in retained_blocks {
                                if (worker + slot).is_multiple_of(3) {
                                    block[index].set_requested_columns(&requested);
                                }
                                assert_eq!(
                                    block[index].cell(id, &mut scratch).unwrap(),
                                    expected_cell
                                );
                            }
                        }
                    }
                }
            });
        }
    });
}

#[test]
fn split_scans_across_state_and_offset_boundaries() {
    let rows: Vec<_> = (0..130usize)
        .map(|index| {
            let mut columns = Vec::with_capacity(2);
            if index == 64 {
                columns.push(Column::new(1, ScalarValue::Bytes(None)));
            } else if index != 63 {
                columns.push(Column::new(
                    1,
                    ScalarValue::Bytes(Some(if index == 65 {
                        Vec::new()
                    } else {
                        vec![index as u8; 3 + index % 5]
                    })),
                ));
            }
            if index == 128 {
                columns.push(Column::new(2, ScalarValue::Bytes(None)));
            } else if index != 127 {
                columns.push(Column::new(
                    2,
                    ScalarValue::Bytes(Some(vec![index as u8; 600 + index % 7])),
                ));
            }
            (
                encode_row_key(82, index as i64 + 1),
                encoded_value(0, &[], index as u64 + 1, &encode_row(columns)),
            )
        })
        .collect();
    let block = build_block(&rows);
    assert_eq!(
        column_value_encodings(&block),
        vec![
            RowV2ColumnValueEncoding::Offset16,
            RowV2ColumnValueEncoding::Offset32,
        ]
    );

    let mut iter = open_block_iterator(Bytes::from(block));
    iter.seek_to_first();
    for (index, (_, encoded)) in rows.iter().enumerate() {
        assert_eq!(
            iter.value().get_value(),
            Value::decode(encoded).get_value(),
            "row {index}"
        );
        if matches!(index, 63 | 64 | 65 | 127 | 128 | 129) {
            assert!(iter.error().is_none(), "row {index}: {:?}", iter.error());
        }
        iter.next();
    }

    // Retain rows during reverse navigation, then read fields in arbitrary
    // order after the iterator releases its block reference.
    iter.seek_to_last();
    let mut retained = Vec::new();
    for row in (0..rows.len()).rev() {
        retained.push((row, iter.row_value(0).unwrap().value));
        iter.prev();
    }
    assert_eq!(iter.variable_value_preparations(), 0);
    drop(iter);
    let mut scratch = Vec::new();
    for (row, value) in retained {
        let expected = Value::decode(&rows[row].1);
        let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
        let RowValue::Columns(columns) = &value else {
            panic!("columnized row must retain its column backing");
        };
        for id in [2, 3, 1, 0] {
            let expected_cell = if let Some(bytes) = expected_row.get(id).unwrap() {
                RowCell::Value(bytes)
            } else if expected_row.search_in_null_ids(id) {
                RowCell::Null
            } else {
                RowCell::Missing
            };
            assert_eq!(columns.cell(id, &mut scratch).unwrap(), expected_cell);
        }
        assert_eq!(value.try_into_bytes().unwrap(), expected.get_value());
    }
}

#[test]
fn split_scans_a_mixed_table_raw_block() {
    let mut rows = Vec::new();
    for (table_id, marker, second_column_id) in [(83_i64, b'a', 7_i64), (84_i64, b'b', 9_i64)] {
        for handle in 0..6_i64 {
            let row = encode_row(vec![
                Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![marker; 3 + handle as usize])),
                ),
                Column::new(
                    second_column_id,
                    ScalarValue::Bytes(Some(vec![handle as u8; 17 + handle as usize])),
                ),
            ]);
            rows.push((
                encode_row_key(table_id, handle),
                encoded_value(0, &[], handle as u64 + 1, &row),
            ));
        }
    }
    let block = build_block(&rows);
    assert_eq!(block[HEADER_BLOCK_MODE_OFFSET], BlockMode::Raw as u8);
    let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&block)).unwrap();
    assert_eq!(view.row_entry(0).unwrap().kind, RecordKind::RawValue);
    assert_eq!(view.row_entry(6).unwrap().kind, RecordKind::RawValue);
    let mut iter = open_block_iterator(Bytes::from(block));

    iter.seek_to_first();
    for (index, (_, encoded)) in rows.iter().enumerate() {
        assert_eq!(
            iter.value().get_value(),
            Value::decode(encoded).get_value(),
            "row {index}"
        );
        iter.next();
    }
}

fn scattered_column_rows() -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..96usize)
        .map(|index| {
            let value = if index.is_multiple_of(7) {
                ScalarValue::Bytes(None)
            } else {
                ScalarValue::Bytes(Some(vec![index as u8]))
            };
            (
                encode_row_key(87, index as i64 + 1),
                encoded_value(
                    0,
                    &[],
                    index as u64 + 1,
                    &encode_row(vec![Column::new(index as i64 + 1, value)]),
                ),
            )
        })
        .collect()
}

#[test]
fn split_sparse_inline_round_trips_scattered_columns() {
    let rows = scattered_column_rows();
    let block = build_block(&rows);
    assert_row_only_hybrid(&block, 2);
    let directory = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let area = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let (_, row_end_width) = hybrid_layout(&block);
    assert_eq!(area - directory, rows.len() * row_end_width);
    assert_round_trip(&block, &rows);

    let mut iter = open_block_iterator(Bytes::from(block));
    for index in [63, 64, 95, 0, 65, 62] {
        iter.seek(InnerKey::from_inner_buf(&rows[index].0));
        assert!(iter.error().is_none(), "row {index}: {:?}", iter.error());
        assert!(iter.key_equals(InnerKey::from_inner_buf(&rows[index].0)));
        assert_eq!(
            iter.value().get_value(),
            Value::decode(&rows[index].1).get_value()
        );
    }
    iter.seek_to_last();
    for (key, encoded) in rows.iter().rev() {
        assert!(iter.key_equals(InnerKey::from_inner_buf(key)));
        assert_eq!(iter.value().get_value(), Value::decode(encoded).get_value());
        iter.prev();
    }
    assert!(matches!(iter.error(), Some(crate::table::Error::Eof)));
}

#[test]
fn split_sparse_inline_reads_four_byte_row_ends_across_64k() {
    const ROW_COUNT: usize = 1024;
    let rows = (0..ROW_COUNT)
        .map(|index| {
            let row = encode_row(vec![Column::new(
                index as i64 + 1,
                ScalarValue::Bytes(Some(vec![index as u8; 64])),
            )]);
            (
                encode_row_key(87, index as i64 + 1),
                encoded_value(0, &[], 1, &row),
            )
        })
        .collect::<Vec<_>>();
    // Build one logical block directly: a 64 KiB SST target would rotate it
    // before the SparseInline record area crosses the 16-bit offset limit.
    let block = build_block(&rows);
    assert_row_only_hybrid(&block, 4);
    let row_ends_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let records_start = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let key_suffixes_start = LittleEndian::read_u32(&block[HEADER_KEY_SUFFIXES_OFFSET..]) as usize;
    let (_, row_end_width) = hybrid_layout(&block);
    assert_eq!(records_start - row_ends_start, ROW_COUNT * row_end_width);
    assert!(key_suffixes_start - records_start > u16::MAX as usize);

    let encoded_end_or_len = |row: usize| {
        (0..row_end_width).fold(0usize, |value, plane| {
            value | (usize::from(block[row_ends_start + plane * ROW_COUNT + row]) << (plane * 8))
        })
    };
    // Row 959 is a cumulative checkpoint. The next lengths cross 65,535
    // between rows 963 and 964.
    let mut end = encoded_end_or_len(959);
    for row in 960..=963 {
        end += encoded_end_or_len(row);
    }
    assert!(end <= u16::MAX as usize);
    end += encoded_end_or_len(964);
    assert!(end > u16::MAX as usize);

    assert_round_trip(&block, &rows);
    let mut iter = open_block_iterator(Bytes::from(block));
    for index in [0, 63, 64, 255, 256, 511, 512, 963, 964, 1023] {
        iter.seek(InnerKey::from_inner_buf(&rows[index].0));
        assert!(iter.error().is_none(), "row {index}: {:?}", iter.error());
        assert!(iter.key_equals(InnerKey::from_inner_buf(&rows[index].0)));
        assert_eq!(
            iter.value().get_value(),
            Value::decode(&rows[index].1).get_value()
        );
        let mut encoded = Vec::new();
        iter.encode_value_into(&mut encoded);
        assert_eq!(encoded.as_slice(), rows[index].1.as_slice());
    }
}

#[test]
fn split_sparse_inline_rejects_invalid_row_ends_and_selected_records() {
    let rows = scattered_column_rows();
    let block = build_block(&rows);
    assert_row_only_hybrid(&block, 2);
    let directory = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    let area = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let first_end =
        usize::from(block[directory]) | (usize::from(block[directory + rows.len()]) << 8);
    let second_len =
        usize::from(block[directory + 1]) | (usize::from(block[directory + rows.len() + 1]) << 8);
    assert_eq!(second_len, 4);
    let second_record = area + first_end;

    let mut bad_final_end = block.clone();
    bad_final_end[directory + rows.len() - 1] -= 1;
    SplitColumnsBlockView::open(Bytes::from(bad_final_end)).unwrap_err();

    for (offset, replacement) in [
        (0, 0),       // Count zero leaves trailing bytes.
        (1, 0),       // Column ID delta zero is invalid.
        (2, u8::MAX), // Value length exceeds the selected record.
    ] {
        let mut corrupted = block.clone();
        corrupted[second_record + offset] = replacement;
        let view = SplitColumnsBlockView::open(Bytes::from(corrupted)).unwrap();
        let entry = view.row_entry(1).unwrap();
        let mut materialization = RowV2MaterializationBuffer::default();
        view.materialize_row_for_entry(entry, &mut materialization)
            .unwrap_err();
    }

    let mut bad_varint = block;
    bad_varint[second_record..second_record + 4].fill(0x80);
    let view = SplitColumnsBlockView::open(Bytes::from(bad_varint)).unwrap();
    let entry = view.row_entry(1).unwrap();
    let mut materialization = RowV2MaterializationBuffer::default();
    view.materialize_row_for_entry(entry, &mut materialization)
        .unwrap_err();
}

#[test]
fn split_sparse_inline_rejects_hidden_bytes_on_selected_raw_row() {
    let mut rows = scattered_column_rows();
    rows[1].1 = encoded_value(0, &[], 2, b"opaque");
    let mut block = build_block(&rows);
    assert_row_only_hybrid(&block, 2);
    let directory = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
    assert_eq!(block[directory + 1], 0);
    assert!(block[directory + 2] > 0);

    // Move one byte of the next row's slice into this Raw row. The total area
    // length stays valid, so validation occurs only when the Raw row is read.
    block[directory + 1] = 1;
    block[directory + 2] -= 1;
    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    assert_eq!(view.row_entry(0).unwrap().kind, RecordKind::RowV2Columns);
    view.row_entry(1).unwrap_err();
}

#[test]
fn split_raw_block_rejects_a_columnized_record_tag() {
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"value".to_vec())),
    )]);
    let rows = vec![
        (encode_row_key(93, 1), encoded_value(0, &[], 2, &row)),
        (
            encode_row_key(94, 1),
            encoded_value(BIT_DELETE, &[], 1, &[]),
        ),
    ];
    let mut block = build_block(&rows);
    assert_eq!(block[HEADER_BLOCK_MODE_OFFSET], BlockMode::Raw as u8);
    let row_area = LittleEndian::read_u32(&block[HEADER_ROW_AREA_OFFSET..]) as usize;
    let key_width = usize::from(block[HEADER_KEY_END_WIDTH_OFFSET]);
    let version_width = usize::from(block[HEADER_VERSION_WIDTH_OFFSET]);
    let second_tag = row_area + rows.len() * (key_width + version_width) + 1;
    block[second_tag] = (block[second_tag] & !0b11) | RecordKind::RowV2Columns as u8;
    SplitColumnsBlockView::open(Bytes::from(block)).unwrap_err();
}

#[test]
fn split_navigation_recovers_after_reverse_and_eof() {
    let rows: Vec<_> = (0..5_i64)
        .map(|handle| {
            let row = encode_row(vec![Column::new(
                1,
                ScalarValue::Bytes(Some(vec![handle as u8; 3 + handle as usize])),
            )]);
            (
                encode_row_key(85, handle),
                encoded_value(0, &[], handle as u64 + 1, &row),
            )
        })
        .collect();
    let block = build_block(&rows);
    let mut iter = open_block_iterator(Bytes::from(block));

    iter.seek(InnerKey::from_inner_buf(&rows[1].0));
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[1].1).get_value()
    );
    iter.prev();
    iter.next();
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[1].1).get_value()
    );

    iter.seek(InnerKey::from_inner_buf(&rows[rows.len() - 2].0));
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[rows.len() - 2].1).get_value()
    );
    iter.next();
    iter.next();
    assert!(iter.error().is_some());
    iter.prev();
    assert!(iter.error().is_none());
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[rows.len() - 1].1).get_value()
    );
}

#[test]
fn split_variable_columns_store_cumulative_byte_planes() {
    for (expected_encoding, base_len) in [
        (RowV2ColumnValueEncoding::Offset16, 3usize),
        (RowV2ColumnValueEncoding::Offset32, 600usize),
    ] {
        let rows: Vec<_> = (0..130usize)
            .map(|index| {
                let value = if matches!(index, 0 | 64 | 128) {
                    Vec::new()
                } else {
                    vec![index as u8; base_len + index % 3]
                };
                let row = encode_row(vec![Column::new(1, ScalarValue::Bytes(Some(value)))]);
                (
                    encode_row_key(79, index as i64 + 1),
                    encoded_value(0, &[], index as u64 + 1, &row),
                )
            })
            .collect();
        let block = build_block(&rows);
        let (stream_start, value_count, width) =
            first_column_value_stream(&block, expected_encoding);
        assert_eq!(value_count, rows.len());

        // Every word is the cumulative end, including positions that used to
        // contain lengths. Empty byte strings repeat the preceding end.
        let mut expected_end = 0usize;
        for (ordinal, (_, encoded)) in rows.iter().enumerate() {
            let value = Value::decode(encoded);
            let row = RowSlice::from_bytes(value.get_value()).unwrap();
            expected_end += row.get(1).unwrap().unwrap().len();
            for plane in 0..width {
                assert_eq!(
                    block[stream_start + plane * value_count + ordinal],
                    (expected_end >> (plane * 8)) as u8,
                    "{expected_encoding:?}, ordinal {ordinal}, plane {plane}",
                );
            }
        }
        assert_round_trip(&block, &rows);

        // Seek across former checkpoints and retain direct views alongside
        // complete-value reads, including empty first and interior values.
        let mut iter = open_block_iterator(Bytes::from(block));
        let mut retained = Vec::new();
        for ordinal in [128usize, 63, 0, 129, 64, 127, 65, 1] {
            iter.seek(InnerKey::from_inner_buf(&rows[ordinal].0));
            let value = iter.row_value(0).unwrap().value;
            assert_eq!(
                iter.value().get_value(),
                Value::decode(&rows[ordinal].1).get_value()
            );
            retained.push((ordinal, value));
        }
        drop(iter);
        let mut scratch = Vec::new();
        for (ordinal, value) in retained {
            let expected = Value::decode(&rows[ordinal].1);
            let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
            let RowValue::Columns(row) = &value else {
                panic!("columnized row must retain its column backing");
            };
            assert_eq!(
                row.cell(1, &mut scratch).unwrap(),
                RowCell::Value(expected_row.get(1).unwrap().unwrap()),
            );
            assert_eq!(value.try_into_bytes().unwrap(), expected.get_value());
        }
    }
}

#[test]
fn split_open_rejects_previous_variable_length_encoding_tags() {
    for (expected_encoding, base_len, previous_tag) in [
        (RowV2ColumnValueEncoding::Offset16, 3usize, 2u8),
        (RowV2ColumnValueEncoding::Offset32, 600usize, 3u8),
    ] {
        let rows = (0..130usize)
            .map(|index| {
                let row = encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![index as u8; base_len + index % 3])),
                )]);
                (
                    encode_row_key(79, index as i64 + 1),
                    encoded_value(0, &[], index as u64 + 1, &row),
                )
            })
            .collect::<Vec<_>>();
        let mut block = build_block(&rows);
        first_column_value_stream(&block, expected_encoding);
        let directory = LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
        assert_eq!(block[directory], 1, "fixture column id must use one byte");
        block[directory + 1] =
            (block[directory + 1] & !0b0001_1100) | (previous_tag << COLUMN_VALUE_SHIFT);

        let error = SplitColumnsBlockView::open(Bytes::from(block)).unwrap_err();
        assert!(error.to_string().contains("unknown column value encoding"));
    }
}

#[test]
fn split_variable_offsets_validate_only_selected_ranges() {
    for (expected_encoding, base_len) in [
        (RowV2ColumnValueEncoding::Offset16, 3usize),
        (RowV2ColumnValueEncoding::Offset32, 600usize),
    ] {
        let rows: Vec<_> = (0..130usize)
            .map(|index| {
                let value = vec![index as u8; base_len + index % 3];
                let row = encode_row(vec![Column::new(1, ScalarValue::Bytes(Some(value)))]);
                (
                    encode_row_key(79, index as i64 + 1),
                    encoded_value(0, &[], index as u64 + 1, &row),
                )
            })
            .collect();
        let block = build_block(&rows);
        let (stream_start, value_count, width) =
            first_column_value_stream(&block, expected_encoding);

        for (ordinal, byte) in [(63usize, 0u8), (127, 0), (64, u8::MAX), (128, u8::MAX)] {
            let mut corrupted = block.clone();
            for plane in 0..width {
                corrupted[stream_start + plane * value_count + ordinal] = byte;
            }
            let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&corrupted)).unwrap();
            let mut buffer = RowV2MaterializationBuffer::default();
            let entry = view.row_entry(ordinal).unwrap();
            view.materialize_row_for_entry(entry, &mut buffer)
                .unwrap_err();
            view.encode_value_for_point_get(entry, &[], &mut Vec::new(), &mut buffer)
                .unwrap_err();

            // Reading an unrelated row must not scan or validate every value
            // in this column. Bad selected ranges remain errors on reuse.
            let mut iter = open_block_iterator(Bytes::from(corrupted));
            iter.seek_to_first();
            let first = iter.row_value(0).unwrap().value;
            let RowValue::Columns(first_row) = &first else {
                panic!("columnized row must retain its column backing");
            };
            assert_eq!(iter.variable_value_preparations(), 0);
            let expected = Value::decode(&rows[0].1);
            let expected_row = RowSlice::from_bytes(expected.get_value()).unwrap();
            let expected_cell = RowCell::Value(expected_row.get(1).unwrap().unwrap());
            let mut scratch = Vec::new();
            assert_eq!(first_row.cell(1, &mut scratch).unwrap(), expected_cell);
            assert_eq!(iter.variable_value_preparations(), 1);

            iter.seek(InnerKey::from_inner_buf(&rows[ordinal].0));
            let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
                panic!("columnized row must retain its column backing");
            };
            for _ in 0..2 {
                row.cell(1, &mut scratch).unwrap_err();
            }
            if byte == u8::MAX {
                // The next value also rejects its invalid preceding end.
                iter.next();
                let RowValue::Columns(next) = iter.row_value(0).unwrap().value else {
                    panic!("columnized row must retain its column backing");
                };
                next.cell(1, &mut scratch).unwrap_err();
            }
            assert_eq!(first_row.cell(1, &mut scratch).unwrap(), expected_cell);
            assert_eq!(first.try_into_bytes().unwrap(), expected.get_value());
        }
    }
}

#[test]
fn split_columnizes_valid_row_v2_and_keeps_row_v1_raw_in_the_same_block() {
    let row_v1 = encode_row_v1_value(1, b"legacy-row");
    let row_v2 = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(vec![b'x'; 64])),
    )]);
    let mut rows = vec![(encode_row_key(86, 1), encoded_value(0, &[], 2, &row_v1))];
    rows.extend((2..=65).map(|handle| {
        (
            encode_row_key(86, handle),
            encoded_value(0, &[], 1, &row_v2),
        )
    }));

    let block = build_block(&rows);
    assert_column_only_hybrid(&block);
    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    assert_eq!(view.row_entry(0).unwrap().kind, RecordKind::RawValue);
    assert_eq!(view.row_entry(1).unwrap().kind, RecordKind::RowV2Columns);
}

#[test]
fn split_retains_checksums_verbatim_in_mixed_row_v2_blocks() {
    let normal = encode_row(vec![Column::new(1, ScalarValue::Bytes(Some(vec![7; 64])))]);
    let mut rows = Vec::new();
    for (id, header) in [(1, 1), (256, 0x0a)] {
        let mut value = encode_row(vec![Column::new(id, ScalarValue::Int(Some(17)))]);
        value[1] |= 2;
        value.extend_from_slice(&[header, 1, 2, 3, 4]);
        if header & 8 != 0 {
            value.extend_from_slice(&[5, 6, 7, 8]);
        }
        let row = RowSlice::from_bytes(&value).unwrap();
        assert!(row.has_checksum());
        row.for_each_column(|_, _| {}).unwrap();
        rows.push((
            encode_row_key(86, rows.len() as i64),
            encoded_value(0, &[], 2, &value),
        ));
    }
    rows.extend((2..66).map(|handle| {
        (
            encode_row_key(86, handle),
            encoded_value(0, &[], 2, &normal),
        )
    }));
    let view = SplitColumnsBlockView::open(build_block(&rows).into()).unwrap();
    assert_eq!(view.row_entry(2).unwrap().kind, RecordKind::RowV2Columns);
    for (i, (_, encoded)) in rows[..2].iter().enumerate() {
        let entry = view.row_entry(i).unwrap();
        assert_eq!(entry.kind, RecordKind::RawValue);
        assert_eq!(
            view.raw_value(entry).unwrap(),
            Value::decode(encoded).get_value()
        );
    }
}

#[test]
fn split_keeps_row_v2_with_invalid_column_layout_as_raw_value() {
    let mut malformed = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"value".to_vec())),
    )]);
    // RowSlice::from_bytes only partitions the wire. Full traversal rejects a
    // zero column ID before invoking the visitor.
    assert_eq!(malformed[6], 1, "fixture must use the small RowV2 layout");
    malformed[6] = 0;
    let row = RowSlice::from_bytes(&malformed).unwrap();
    let mut visited = false;
    assert!(row.for_each_column(|_, _| visited = true).is_err());
    assert!(!visited);

    let key = encode_row_key(209, 1);
    let encoded = encoded_value(0, b"meta", 7, &malformed);
    let rows = vec![(key.clone(), encoded.clone())];
    let block = build_block(&rows);
    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    let entry = view.row_entry(0).unwrap();
    assert_eq!(entry.kind, RecordKind::RawValue);
    assert_eq!(view.raw_value(entry).unwrap(), malformed);

    let table = build_split_sst(113, &rows);
    let mut iter = table.new_iterator(false, false);
    iter.seek(InnerKey::from_inner_buf(&key)).unwrap();
    assert!(iter.valid());
    assert_eq!(iter.key().to_vec(), key);
    assert_eq!(iter.value().get_value(), malformed);
    assert_split_point_get(&table, &rows[0].0, u64::MAX, &encoded);
}

#[test]
fn split_mixed_table_raw_block_keeps_special_records_aligned() {
    let mut rows = Vec::new();
    for (table_id, marker) in [(11_i64, b'a'), (22_i64, b'b')] {
        for handle in 0..32_i64 {
            let key = encode_row_key(table_id, handle);
            let row = encode_row(vec![
                Column::new(1, ScalarValue::Bytes(Some(vec![marker; 48]))),
                Column::new(7, ScalarValue::Bytes(Some(vec![(handle % 8) as u8; 64]))),
            ]);
            rows.push((key, encoded_value(0, &[], 100 + handle as u64, &row)));
        }
    }
    // A tombstone and a blob reference remain distinct record kinds in Raw mode.
    let tombstone_key = encode_row_key(22, 32);
    rows.push((tombstone_key, encoded_value(BIT_DELETE, &[], 999, &[])));
    let blob_key = encode_row_key(22, 33);
    let blob_ref = BlobRef::new(8, 21, 34, 55);
    let mut blob_bytes = [0u8; BLOB_REF_WIRE_LEN];
    blob_ref.serialize(&mut blob_bytes);
    rows.push((
        blob_key,
        encoded_value(BIT_BLOB_REF, &[], 1000, &blob_bytes),
    ));

    let block = build_block(&rows);
    assert_eq!(block[HEADER_BLOCK_MODE_OFFSET], BlockMode::Raw as u8);
    let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&block)).unwrap();
    assert_eq!(view.row_entry(0).unwrap().kind, RecordKind::RawValue);
    assert_eq!(view.row_entry(32).unwrap().kind, RecordKind::RawValue);
    let mut iter = open_block_iterator(Bytes::from(block));
    iter.seek(InnerKey::from_inner_buf(&rows[32].0));
    assert_eq!(
        iter.value().get_value(),
        Value::decode(&rows[32].1).get_value()
    );
    iter.seek(InnerKey::from_inner_buf(&rows[64].0));
    assert!(iter.value().is_deleted());
    iter.next();
    assert!(iter.value().is_blob_ref());
    assert_eq!(iter.value().get_blob_ref(), blob_ref);
}

#[test]
fn split_rank_ordinals_keep_blob_and_old_version_arenas_aligned() {
    let blob_a = BlobRef::new(1, 2, 3, 4);
    let blob_b = BlobRef::new(11, 12, 13, 14);
    let mut blob_a_bytes = [0u8; BLOB_REF_WIRE_LEN];
    let mut blob_b_bytes = [0u8; BLOB_REF_WIRE_LEN];
    blob_a.serialize(&mut blob_a_bytes);
    blob_b.serialize(&mut blob_b_bytes);
    let rows = vec![
        (b"row-0".to_vec(), encoded_value(0, b"", 40, b"raw-a"), 401),
        (
            b"row-1".to_vec(),
            encoded_value(BIT_BLOB_REF, b"", 39, &blob_a_bytes),
            0,
        ),
        (b"row-2".to_vec(), encoded_value(0, b"", 38, b"raw-b"), 402),
        (
            b"row-3".to_vec(),
            encoded_value(BIT_BLOB_REF, b"", 37, &blob_b_bytes),
            0,
        ),
    ];
    let block = build_block_with_old_versions(&rows);
    let view = SplitColumnsBlockView::open(Bytes::from(block.clone())).unwrap();

    assert_eq!(
        view.blob_ref(view.row_entry(1).unwrap()).unwrap(),
        &blob_a_bytes
    );
    assert_eq!(
        view.blob_ref(view.row_entry(3).unwrap()).unwrap(),
        &blob_b_bytes
    );
    assert_eq!(
        view.old_version_for_entry(view.row_entry(0).unwrap())
            .unwrap(),
        Some(401)
    );
    assert_eq!(
        view.old_version_for_entry(view.row_entry(2).unwrap())
            .unwrap(),
        Some(402)
    );

    let mut iter = open_block_iterator(Bytes::from(block));
    iter.seek(InnerKey::from_inner_buf(&rows[1].0));
    assert_eq!(iter.value().get_blob_ref(), blob_a);
    iter.next();
    iter.next();
    assert_eq!(iter.value().get_blob_ref(), blob_b);
}

#[test]
fn split_user_metadata_offsets_are_partitioned() {
    let rows = vec![
        (
            b"a".to_vec(),
            encoded_value(
                0,
                b"x",
                1,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(b"one".to_vec())),
                )]),
            ),
        ),
        (
            b"b".to_vec(),
            encoded_value(
                0,
                b"longer",
                2,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(b"two".to_vec())),
                )]),
            ),
        ),
        (
            b"c".to_vec(),
            encoded_value(
                0,
                b"",
                3,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(b"three".to_vec())),
                )]),
            ),
        ),
    ];
    let block = build_block(&rows);
    assert_eq!(block[HEADER_USER_META_MODE_OFFSET], USER_META_OFFSETS16);
    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    for (row, expected) in rows.iter().enumerate() {
        let entry = view.row_entry(row).unwrap();
        assert_eq!(
            view.user_meta_for_entry(entry).unwrap(),
            Value::decode(&expected.1).user_meta()
        );
    }
}

fn variable_user_metadata_rows() -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..4)
        .map(|row| {
            let user_meta = vec![b'm'; row + 1];
            (
                format!("key-{row}").into_bytes(),
                encoded_value(
                    0,
                    &user_meta,
                    row as u64 + 1,
                    &encode_row(vec![Column::new(
                        1,
                        ScalarValue::Bytes(Some(vec![row as u8])),
                    )]),
                ),
            )
        })
        .collect()
}

fn user_metadata_offsets16_layout(block: &[u8], row_count: usize) -> (usize, usize) {
    assert_eq!(block[HEADER_USER_META_MODE_OFFSET], USER_META_OFFSETS16);
    let offsets_start = LittleEndian::read_u32(&block[HEADER_USER_METAS_OFFSET..]) as usize;
    let arena_end = LittleEndian::read_u32(&block[HEADER_RAW_VALUES_OFFSET..]) as usize;
    let values_start = offsets_start + row_count * std::mem::size_of::<u16>();
    assert!(values_start <= arena_end);
    (offsets_start, arena_end - values_start)
}

#[test]
fn split_rejects_variable_user_metadata_final_offset_mismatch_on_open() {
    let rows = variable_user_metadata_rows();
    let mut block = build_block(&rows);
    let (offsets_start, values_len) = user_metadata_offsets16_layout(&block, rows.len());
    let final_offset = offsets_start + (rows.len() - 1) * std::mem::size_of::<u16>();
    LittleEndian::write_u16(
        &mut block[final_offset..],
        u16::try_from(values_len - 1).unwrap(),
    );

    let error = SplitColumnsBlockView::open(Bytes::from(block)).unwrap_err();
    assert!(
        error.to_string().contains("unowned bytes"),
        "unexpected final user metadata offset error: {}",
        error,
    );
}

#[test]
fn split_validates_intermediate_user_metadata_offsets_lazily() {
    let rows = variable_user_metadata_rows();
    let block = build_block(&rows);
    let (offsets_start, values_len) = user_metadata_offsets16_layout(&block, rows.len());
    let corrupt_offset = offsets_start + std::mem::size_of::<u16>();

    // Offset 1 is either before offset 0 or beyond the payload. The final
    // offset remains intact, so opening and rows that do not use offset 1 stay
    // valid; row 1 must fail instead of returning corrupted metadata.
    for corrupted_end in [0, u16::try_from(values_len + 1).unwrap()] {
        let mut corrupted = block.clone();
        LittleEndian::write_u16(&mut corrupted[corrupt_offset..], corrupted_end);
        let view = SplitColumnsBlockView::open(Bytes::from(corrupted.clone())).unwrap();

        let bad_entry = view.row_entry(1).unwrap();
        let error = view.user_meta_for_entry(bad_entry).unwrap_err();
        assert!(
            error.to_string().contains("range is invalid"),
            "unexpected intermediate user metadata offset error: {}",
            error,
        );

        let mut iter = open_block_iterator(Bytes::from(corrupted));
        for row in [0, rows.len() - 1] {
            iter.seek(InnerKey::from_inner_buf(&rows[row].0));
            assert!(iter.error().is_none());
            assert_eq!(
                iter.value().user_meta(),
                Value::decode(&rows[row].1).user_meta()
            );
        }
        iter.seek(InnerKey::from_inner_buf(&rows[1].0));
        assert!(iter.error().is_none());
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| iter.value()));
        result.expect_err("corrupt user metadata was returned");
    }
}

#[test]
fn split_fixed_key_suffixes_survive_prefix_changes_fallback_and_reset() {
    let keys: &[&[u8]] = &[b"aaaa", b"aaab", b"baac", b"zzzzz"];
    let mut builder = SplitColumnsBlockBuilder::new();
    let mut rows = Vec::new();
    for (index, key) in keys.iter().enumerate() {
        let encoded = encoded_value(0, &[], index as u64 + 1, b"raw");
        builder.add_entry(key, Value::decode(&encoded), None);
        rows.push((key.to_vec(), encoded));
        let mut block = Vec::new();
        builder.finish_into(&mut block).unwrap();
        assert_eq!(builder.uncompressed_size(), block.len());
        assert_eq!(
            block[HEADER_KEY_END_WIDTH_OFFSET],
            if index < 3 { 0 } else { 2 }
        );
        let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&block)).unwrap();
        assert_eq!(view.common_prefix().len(), [4, 3, 0, 0][index]);
        assert_round_trip(&block, &rows);
    }

    // A fresh block can use the fixed mode again after the previous block
    // fell back to variable lengths. Repeated versions need zero suffix bytes.
    builder.reset();
    rows.clear();
    for version in [2, 1] {
        let encoded = encoded_value(0, &[], version, b"raw");
        builder.add_entry(b"same-key", Value::decode(&encoded), None);
        rows.push((b"same-key".to_vec(), encoded));
        let mut block = Vec::new();
        builder.finish_into(&mut block).unwrap();
        assert_eq!(builder.uncompressed_size(), block.len());
        assert_eq!(block[HEADER_KEY_END_WIDTH_OFFSET], 0);
        assert_eq!(
            LittleEndian::read_u32(&block[HEADER_KEY_SUFFIXES_OFFSET..]),
            LittleEndian::read_u32(&block[HEADER_OLD_VERSIONS_OFFSET..]),
        );
        assert_round_trip(&block, &rows);
    }
}

#[test]
fn split_key_suffix_modes_seek_and_reverse_across_stride_boundaries() {
    for (key_len, variable, expected_width) in [(600, false, 0), (3, true, 2), (600, true, 4)] {
        let rows = (0..130u8)
            .map(|index| {
                let mut key = vec![b'x'; key_len + usize::from(variable) * usize::from(index % 2)];
                // Ordinary inner keys must not start with the API v2 keyspace marker.
                key[0] = b'k';
                key[1] = index;
                (key, encoded_value(0, &[], u64::from(index) + 1, b"raw"))
            })
            .collect::<Vec<_>>();
        let block = build_block(&rows);
        assert_eq!(block[HEADER_KEY_END_WIDTH_OFFSET], expected_width);
        let suffix_start = LittleEndian::read_u32(&block[HEADER_KEY_SUFFIXES_OFFSET..]) as usize;
        let suffix_end = LittleEndian::read_u32(&block[HEADER_OLD_VERSIONS_OFFSET..]) as usize;
        assert_eq!(
            suffix_end - suffix_start,
            rows.len() * (key_len - 1) + usize::from(variable) * 65
        );
        assert_eq!(
            suffix_end - suffix_start > u16::MAX as usize,
            key_len == 600
        );
        assert_round_trip(&block, &rows);

        let mut iter = open_block_iterator(Bytes::from(block));
        for row in [0, 63, 64, 65, 127, 128, 129] {
            iter.seek(InnerKey::from_inner_buf(&rows[row].0));
            assert!(iter.error().is_none());
            assert!(iter.key_equals(InnerKey::from_inner_buf(&rows[row].0)));
            assert_eq!(iter.value_version(), row as u64 + 1);
        }
        let mut between = rows[63].0.clone();
        *between.last_mut().unwrap() += 1;
        iter.seek(InnerKey::from_inner_buf(&between));
        assert!(iter.key_equals(InnerKey::from_inner_buf(&rows[64].0)));

        iter.seek_to_last();
        for (key, encoded) in rows.iter().rev() {
            assert!(iter.key_equals(InnerKey::from_inner_buf(key)));
            assert_eq!(iter.value_version(), Value::decode(encoded).version);
            iter.prev();
        }
        assert!(matches!(iter.error(), Some(crate::table::Error::Eof)));
    }
}

#[test]
fn split_rejects_nonintegral_fixed_key_suffix_arena() {
    let rows = [b"aa".as_slice(), b"bb", b"cc"]
        .iter()
        .map(|key| (key.to_vec(), encoded_value(0, &[], 1, b"raw")))
        .collect::<Vec<_>>();
    let mut block = build_block(&rows);
    assert_eq!(block[HEADER_KEY_END_WIDTH_OFFSET], 0);
    let suffix_start = LittleEndian::read_u32(&block[HEADER_KEY_SUFFIXES_OFFSET..]);
    LittleEndian::write_u32(&mut block[HEADER_KEY_SUFFIXES_OFFSET..], suffix_start + 1);
    let error = SplitColumnsBlockView::open(Bytes::from(block)).unwrap_err();
    assert!(error.to_string().contains("fixed key suffix arena"));
}

#[test]
fn split_fixed_user_metadata_uses_no_per_row_offsets() {
    let rows: Vec<_> = (0..8)
        .map(|index| {
            (
                format!("k-{index}").into_bytes(),
                encoded_value(
                    0,
                    b"meta",
                    index + 1,
                    &encode_row(vec![Column::new(
                        1,
                        ScalarValue::Bytes(Some(vec![index as u8])),
                    )]),
                ),
            )
        })
        .collect();
    let block = build_block(&rows);
    assert_eq!(block[HEADER_USER_META_MODE_OFFSET], USER_META_FIXED);
    assert_round_trip(&block, &rows);

    // A fixed width is shared by all rows and must fit in Value's u8 length.
    let open = |len| {
        let start = LittleEndian::read_u32(&block[HEADER_USER_METAS_OFFSET..]) as usize;
        let end = LittleEndian::read_u32(&block[HEADER_RAW_VALUES_OFFSET..]) as usize;
        let mut body = block[..start].to_vec();
        body.resize(start + len, 0xab);
        body.extend_from_slice(&block[end..]);
        for offset in [
            HEADER_RAW_VALUES_OFFSET,
            HEADER_BLOB_REFS_OFFSET,
            HEADER_BODY_LEN_OFFSET,
        ] {
            let tail = LittleEndian::read_u32(&block[offset..]) as usize - end;
            LittleEndian::write_u32(&mut body[offset..], (start + len + tail) as u32);
        }
        SplitColumnsBlockView::open(body.into())
    };
    let max_width = usize::from(u8::MAX);
    let view = open(rows.len() * max_width).unwrap();
    let last = view.row_entry(rows.len() - 1).unwrap();
    assert_eq!(
        view.user_meta_for_entry(last).unwrap(),
        [0xab; u8::MAX as usize]
    );
    open(rows.len() * max_width - 1).unwrap_err();
    open(rows.len() * (max_width + 1)).unwrap_err();
}

#[test]
fn split_rank_checkpoints_cover_exact_stride_boundaries() {
    assert_eq!(ROW_RANK_ENTRY_LEN, 12);
    assert_eq!(COLUMN_RANK_ENTRY_LEN, 2);

    for row_count in [63, 64, 65, 128] {
        let rows = rows_with_constant_column(row_count);
        let block = build_block(&rows);
        assert_round_trip(&block, &rows);

        let row_area = LittleEndian::read_u32(&block[HEADER_ROW_AREA_OFFSET..]) as usize;
        let mode_directory =
            LittleEndian::read_u32(&block[HEADER_MODE_SECTION_1_OFFSET..]) as usize;
        let key_width = usize::from(block[HEADER_KEY_END_WIDTH_OFFSET]);
        let version_width = usize::from(block[HEADER_VERSION_WIDTH_OFFSET]);
        let (raw_offsets_start, raw_count, raw_offset_width) =
            raw_value_offset_layout(&block, row_count);
        let summary_width = usize::from(block[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET])
            + usize::from(block[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET]);
        assert_eq!(
            raw_offsets_start,
            row_area + row_count * (key_width + version_width + 1 + summary_width)
        );
        let fixed_streams = row_count * (key_width + version_width + 1 + summary_width)
            + raw_count * raw_offset_width;
        assert_eq!(
            mode_directory - row_area - fixed_streams,
            row_count.div_ceil(RANK_CHECKPOINT_STRIDE) * ROW_RANK_ENTRY_LEN,
        );
    }
}

#[test]
fn split_raw_value_offsets_support_sparse_ordinals_across_strides() {
    const ROW_COUNT: usize = 140;
    let mut rows = Vec::with_capacity(ROW_COUNT);
    let mut columnized_rows = Vec::new();
    for index in 0..ROW_COUNT {
        let key = encode_row_key(208, index as i64 + 1);
        let value = if index % 3 == 2 {
            columnized_rows.push(index);
            encode_row(vec![Column::new(
                1,
                ScalarValue::Bytes(Some(vec![index as u8; 4])),
            )])
        } else {
            format!("raw-value-{index:03}").into_bytes()
        };
        rows.push((key, encoded_value(0, &[], index as u64 + 1, &value)));
    }

    let block = build_block(&rows);
    let (_, raw_count, raw_offset_width) = raw_value_offset_layout(&block, ROW_COUNT);
    assert_eq!(raw_count, ROW_COUNT - columnized_rows.len());
    assert_eq!(raw_offset_width, 2);

    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    for (index, (_, value)) in rows.iter().enumerate() {
        let entry = view.row_entry(index).unwrap();
        if columnized_rows.contains(&index) {
            assert_eq!(entry.kind, RecordKind::RowV2Columns);
        } else {
            assert_eq!(entry.kind, RecordKind::RawValue);
            assert_eq!(
                view.raw_value(entry).unwrap(),
                Value::decode(value).get_value()
            );
        }
    }
}

#[test]
fn split_round_trips_empty_constant_and_old_version_links() {
    let rows: Vec<_> = (0..70)
        .map(|index| {
            let row = encode_row(vec![
                Column::new(1, ScalarValue::Bytes(Some(Vec::new()))),
                Column::new(
                    2,
                    if index % 2 == 0 {
                        ScalarValue::Bytes(None)
                    } else {
                        ScalarValue::Bytes(Some(vec![b'x']))
                    },
                ),
            ]);
            (
                encode_row_key(89, index as i64 + 1),
                encoded_value(0, &[], 1000 + index as u64, &row),
                500 + index as u64,
            )
        })
        .collect();
    let block = build_block_with_old_versions(&rows);
    let view = SplitColumnsBlockView::open(Bytes::from(block.clone())).unwrap();
    for (index, (_, value, old_version)) in rows.iter().enumerate() {
        let entry = view.row_entry(index).unwrap();
        assert_eq!(
            view.old_version_for_entry(entry).unwrap(),
            Some(*old_version)
        );
        assert_ne!(entry.meta & BIT_HAS_OLD_VERSION, 0);
        let mut iter = open_block_iterator(Bytes::from(block.clone()));
        iter.seek(InnerKey::from_inner_buf(&rows[index].0));
        assert_eq!(iter.value().version, Value::decode(value).version);
        assert_eq!(iter.value().get_value(), Value::decode(value).get_value());
        let mut encoded = Vec::new();
        iter.encode_value_into(&mut encoded);
        let mut expected = value.clone();
        expected[0] |= BIT_HAS_OLD_VERSION;
        assert_eq!(encoded, expected);
    }
}

fn repeated_entropy_value(slot: usize) -> Vec<u8> {
    let mut state = (slot as u64)
        .wrapping_add(1)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15);
    let mut value = Vec::with_capacity(64);
    for _ in 0..8 {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state = state.wrapping_mul(0x2545_f491_4f6c_dd1d);
        value.extend_from_slice(&state.to_le_bytes());
    }
    value
}

#[test]
fn split_keeps_long_period_repetition_in_the_base_stream() {
    // The second half repeats the first 256-value sequence verbatim. Zstd can
    // encode that long base-stream repetition more compactly than the sorted
    // dictionary plus its offset and index streams.
    let rows: Vec<_> = (0..512usize)
        .map(|index| {
            let key = encode_row_key(73, index as i64 + 1);
            let row = encode_row(vec![Column::new(
                1,
                ScalarValue::Bytes(Some(repeated_entropy_value(index % 256))),
            )]);
            (key, encoded_value(0, &[], index as u64 + 1, &row))
        })
        .collect();
    let mut builder = SplitColumnsBlockBuilder::new();
    for (key, value) in &rows {
        builder.add_entry(key, Value::decode(value), None);
    }
    let mut body = Vec::new();
    builder.finish_into(&mut body).unwrap();
    assert_eq!(
        column_value_encodings(&body),
        vec![RowV2ColumnValueEncoding::FixedWidth]
    );
    assert_round_trip(&body, &rows);
}

fn dictionary_friendly_values() -> Vec<Vec<u8>> {
    let mut distinct = (0..190usize)
        .map(|index| {
            (0..256usize)
                .map(|offset| ((index + offset) & 0xff) as u8)
                .collect::<Vec<_>>()
        })
        .collect::<Vec<_>>();
    let mut state = 42u64;
    for index in (1..distinct.len()).rev() {
        state ^= state >> 12;
        state ^= state << 25;
        state ^= state >> 27;
        state = state.wrapping_mul(0x2545_f491_4f6c_dd1d);
        distinct.swap(index, state as usize % (index + 1));
    }
    let mut values = distinct;
    values.push(values[0].clone());
    values.push(values[73].clone());
    values
}

#[test]
fn split_selects_dictionary_for_small_raw_overhead_with_similarity_gain() {
    // Two repeated 64-byte values save less than the packed ID stream costs.
    // Keep exercising similarity-based admission despite the smaller dictionary
    // layout.
    let values = dictionary_friendly_values()
        .into_iter()
        .map(|mut value| {
            value.truncate(64);
            value
        })
        .collect::<Vec<_>>();
    let rows = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let key = encode_row_key(74, index as i64 + 1);
            let row = encode_row(vec![Column::new(
                1,
                ScalarValue::Bytes(Some(value.clone())),
            )]);
            (key, encoded_value(0, &[], index as u64 + 1, &row))
        })
        .collect::<Vec<_>>();
    let block = build_block(&rows);
    assert_eq!(
        column_value_encodings(&block),
        vec![RowV2ColumnValueEncoding::Dictionary]
    );
    assert_round_trip(&block, &rows);
}

#[test]
fn split_row_views_reuse_dictionary_layout_and_preserve_lazy_errors() {
    let rows = dictionary_friendly_values()
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            (
                encode_row_key(321, index as i64),
                encoded_value(
                    0,
                    &[],
                    1,
                    &encode_row(vec![Column::new(1, ScalarValue::Bytes(Some(value)))]),
                ),
            )
        })
        .collect::<Vec<_>>();
    let body = build_block(&rows);
    assert_eq!(
        column_value_encodings(&body),
        vec![RowV2ColumnValueEncoding::Dictionary]
    );
    let mut iter = open_block_iterator(Bytes::copy_from_slice(&body));
    let mut scratch = Vec::new();
    let mut retained = Vec::new();
    for index in [0, 63, 64, 127, 128, 191, 0] {
        iter.seek(InnerKey::from_inner_buf(&rows[index].0));
        let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
            panic!("dictionary row must retain field access");
        };
        assert_eq!(
            iter.value().get_value(),
            Value::decode(&rows[index].1).get_value()
        );
        retained.push((index, row));
    }
    assert_eq!(iter.column_lookup_counts(), (0, 0));

    for (index, row) in &retained {
        let canonical = Value::decode(&rows[*index].1);
        let canonical_row = RowSlice::from_bytes(canonical.get_value()).unwrap();
        assert_eq!(
            row.cell(1, &mut scratch).unwrap(),
            RowCell::Value(canonical_row.get(1).unwrap().unwrap())
        );
    }

    // The only column is AllValue, so its dictionary begins at the column area.
    let dictionary_start = LittleEndian::read_u32(&body[HEADER_MODE_SECTION_2_OFFSET..]) as usize;
    let dictionary_count = usize::from(LittleEndian::read_u16(&body[dictionary_start..]));
    // All entries have the same width, so IDs immediately follow the header.
    assert_eq!(body[dictionary_start + 2], 0x80);
    let indexes_start = dictionary_start + 3;
    assert!(dictionary_count < usize::from(u8::MAX));

    for bad_header in [true, false] {
        let mut corrupted = body.clone();
        if bad_header {
            corrupted[dictionary_start + 2] = 3;
        } else {
            corrupted[indexes_start] = u8::MAX;
        }
        let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&corrupted)).unwrap();
        let mut buffer = RowV2MaterializationBuffer::default();
        view.materialize_row_for_entry(view.row_entry(0).unwrap(), &mut buffer)
            .unwrap_err();

        let mut iter = open_block_iterator(Bytes::from(corrupted));
        iter.seek_to_first();
        let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
            panic!("dictionary row must retain field access");
        };
        assert_eq!(iter.column_lookup_counts(), (0, 0));
        row.cell(1, &mut scratch).unwrap_err();

        // An invalid header affects the whole column. A bad per-row index
        // must not make another row's valid dictionary index unreadable.
        iter.next();
        let RowValue::Columns(next) = iter.row_value(0).unwrap().value else {
            panic!("dictionary row must retain field access");
        };
        if bad_header {
            next.cell(1, &mut scratch).unwrap_err();
        } else {
            let canonical = iter.value();
            let canonical_row = RowSlice::from_bytes(canonical.get_value()).unwrap();
            assert_eq!(
                next.cell(1, &mut scratch).unwrap(),
                RowCell::Value(canonical_row.get(1).unwrap().unwrap())
            );
        }
    }
}

#[test]
fn split_dictionary_preserves_missing_null_empty_and_inline_cells() {
    let dictionary = [
        b"".as_slice(),
        b"dictionary-value-alpha",
        b"dictionary-value-beta-long",
    ];
    let rows = (0..129usize)
        .map(|row| {
            let mut columns = vec![Column::new(
                2,
                ScalarValue::Bytes(Some(format!("inline-{row}").into_bytes())),
            )];
            match row % 4 {
                0 => {}
                1 => columns.push(Column::new(1, ScalarValue::Bytes(None))),
                _ => columns.push(Column::new(
                    1,
                    ScalarValue::Bytes(Some(dictionary[row % 3].to_vec())),
                )),
            }
            (
                encode_row_key(322, row as i64),
                encoded_value(0, &[], 1, &encode_row(columns)),
            )
        })
        .collect::<Vec<_>>();
    let mut builder = SplitColumnsBlockBuilder::new();
    builder.force_implicit_columns_for_test(&[1]);
    for (key, value) in &rows {
        builder.add_entry(key, Value::decode(value), None);
    }
    builder
        .prepare_finish(NO_COMPRESSION, 0, usize::MAX)
        .unwrap();
    let mut body = Vec::new();
    builder.finish_into(&mut body).unwrap();
    let (column_count, row_end_width) = hybrid_layout(&body);
    assert_eq!(column_count, 1);
    assert!(row_end_width > 0);
    assert_eq!(
        hybrid_column_value_encodings(&body),
        vec![RowV2ColumnValueEncoding::Dictionary]
    );
    assert_round_trip(&body, &rows);

    let mut iter = open_block_iterator(Bytes::from(body));
    let mut retained = Vec::new();
    for index in [0usize, 1, 2, 3, 63, 64, 65, 126, 127, 128] {
        iter.seek(InnerKey::from_inner_buf(&rows[index].0));
        let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
            panic!("dictionary row must retain field access");
        };
        retained.push((index, row));
    }
    drop(iter);
    let mut scratch = Vec::new();
    for (index, row) in &retained {
        let expected = match index % 4 {
            0 => RowCell::Missing,
            1 => RowCell::Null,
            _ => RowCell::Value(dictionary[index % 3]),
        };
        assert_eq!(row.cell(1, &mut scratch).unwrap(), expected);
        assert_eq!(
            row.cell(2, &mut scratch).unwrap(),
            RowCell::Value(format!("inline-{index}").as_bytes())
        );
        assert_eq!(
            RowValue::Columns(row.clone()).try_as_bytes().unwrap(),
            Value::decode(&rows[*index].1).get_value()
        );
    }
}

#[test]
fn split_keeps_sparse_random_repeats_in_the_base_stream() {
    let mut values = (0..190usize)
        .map(repeated_entropy_value)
        .collect::<Vec<_>>();
    values.push(values[0].clone());
    values.push(values[73].clone());
    let rows = values
        .iter()
        .enumerate()
        .map(|(index, value)| {
            let key = encode_row_key(75, index as i64 + 1);
            let row = encode_row(vec![Column::new(
                1,
                ScalarValue::Bytes(Some(value.clone())),
            )]);
            (key, encoded_value(0, &[], index as u64 + 1, &row))
        })
        .collect::<Vec<_>>();
    let block = build_block(&rows);
    assert_eq!(
        column_value_encodings(&block),
        vec![RowV2ColumnValueEncoding::FixedWidth]
    );
    assert_round_trip(&block, &rows);
}

#[test]
fn split_selects_base_and_dictionary_independently_per_column() {
    let mut state = 42u64;
    let rows = (0..512usize)
        .map(|index| {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            state = state.wrapping_mul(0x2545_f491_4f6c_dd1d);
            let key = encode_row_key(76, index as i64 + 1);
            let dictionary = format!("category-{:02}", state % 8).into_bytes();
            let base = repeated_entropy_value(index % 256);
            let row = encode_row(vec![
                Column::new(1, ScalarValue::Bytes(Some(dictionary))),
                Column::new(2, ScalarValue::Bytes(Some(base))),
            ]);
            (key, encoded_value(0, &[], index as u64 + 1, &row))
        })
        .collect::<Vec<_>>();
    let block = build_block(&rows);
    assert_eq!(
        column_value_encodings(&block),
        vec![
            RowV2ColumnValueEncoding::Dictionary,
            RowV2ColumnValueEncoding::FixedWidth,
        ]
    );
    assert_round_trip(&block, &rows);
}

#[test]
fn split_rejects_bad_magic_unknown_flags_and_section_offsets() {
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"value".to_vec())),
    )]);
    let block = build_block(&[(b"k".to_vec(), encoded_value(0, &[], 1, &row))]);

    let mut bad_magic = block.clone();
    bad_magic[HEADER_MAGIC_OFFSET] ^= u8::MAX;
    let _error = SplitColumnsBlockView::open(Bytes::from(bad_magic)).unwrap_err();

    let mut unknown_flags = block.clone();
    let flags = LittleEndian::read_u16(&unknown_flags[HEADER_FLAGS_OFFSET..]);
    LittleEndian::write_u16(&mut unknown_flags[HEADER_FLAGS_OFFSET..], flags | (1 << 15));
    let _error = SplitColumnsBlockView::open(Bytes::from(unknown_flags)).unwrap_err();

    let mut bad_offsets = block;
    let row_area = LittleEndian::read_u32(&bad_offsets[HEADER_ROW_AREA_OFFSET..]);
    LittleEndian::write_u32(
        &mut bad_offsets[HEADER_MODE_SECTION_1_OFFSET..],
        row_area.saturating_sub(1),
    );
    let _error = SplitColumnsBlockView::open(Bytes::from(bad_offsets)).unwrap_err();
}

#[test]
fn split_rejects_nonzero_mode_reserved_bytes_and_unknown_mode() {
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"value".to_vec())),
    )]);
    let block = build_block(&[(encode_row_key(88, 1), encoded_value(0, &[], 1, &row))]);
    let mut reserved = block.clone();
    reserved[HEADER_BLOCK_MODE_OFFSET + 3] = 1;
    SplitColumnsBlockView::open(Bytes::from(reserved)).unwrap_err();

    for mode in [1, 2, 3, u8::MAX] {
        let mut unknown_mode = block.clone();
        unknown_mode[HEADER_BLOCK_MODE_OFFSET] = mode;
        let error = SplitColumnsBlockView::open(Bytes::from(unknown_mode)).unwrap_err();
        assert!(error.to_string().contains("unknown block mode"));
    }
}

#[test]
fn split_rejects_row_summary_flags_and_widths_inconsistent_with_block_mode() {
    let rows = rows_with_implicit_and_inline_columns();
    let hybrid = build_block_with_implicit_columns(&rows, &[5]);
    let mut invalid_rank = hybrid.clone();
    let first = row_rank_checkpoint(&hybrid, rows.len(), 0);
    invalid_rank[first] = 1;
    SplitColumnsBlockView::open(invalid_rank.into()).unwrap_err();

    let flags = LittleEndian::read_u16(&hybrid[HEADER_FLAGS_OFFSET..]);
    assert_ne!(flags & HAS_ROW_SUMMARIES_FLAG, 0);
    let mut missing_flag = hybrid.clone();
    LittleEndian::write_u16(
        &mut missing_flag[HEADER_FLAGS_OFFSET..],
        flags & !HAS_ROW_SUMMARIES_FLAG,
    );
    SplitColumnsBlockView::open(Bytes::from(missing_flag)).unwrap_err();

    for offset in [
        HEADER_ROW_VALUE_LEN_WIDTH_OFFSET,
        HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET,
    ] {
        for width in [0, 3, 8] {
            let mut corrupted = hybrid.clone();
            corrupted[offset] = width;
            SplitColumnsBlockView::open(Bytes::from(corrupted)).unwrap_err();
        }
    }

    let raw = build_block(&[(b"k".to_vec(), encoded_value(0, &[], 1, b"raw-value"))]);
    assert_eq!(raw[HEADER_BLOCK_MODE_OFFSET], BlockMode::Raw as u8);
    let flags = LittleEndian::read_u16(&raw[HEADER_FLAGS_OFFSET..]);
    assert_eq!(flags & HAS_ROW_SUMMARIES_FLAG, 0);
    let mut unexpected_flag = raw.clone();
    LittleEndian::write_u16(
        &mut unexpected_flag[HEADER_FLAGS_OFFSET..],
        flags | HAS_ROW_SUMMARIES_FLAG,
    );
    SplitColumnsBlockView::open(Bytes::from(unexpected_flag)).unwrap_err();
    for offset in [
        HEADER_ROW_VALUE_LEN_WIDTH_OFFSET,
        HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET,
    ] {
        assert_eq!(raw[offset], 0);
        let mut corrupted = raw.clone();
        corrupted[offset] = 1;
        SplitColumnsBlockView::open(Bytes::from(corrupted)).unwrap_err();
    }
}

#[test]
fn split_uses_one_body_magic() {
    let block = build_block(&[(b"k".to_vec(), encoded_value(0, &[], 1, b"raw-value"))]);
    assert_eq!(
        &block[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()],
        SPLIT_COLUMNS_BLOCK_MAGIC
    );

    let mut numeric_marker = block;
    numeric_marker[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + 4]
        .copy_from_slice(&2_u32.to_le_bytes());
    let _error = SplitColumnsBlockView::open(Bytes::from(numeric_marker)).unwrap_err();
}

#[test]
fn legacy_padded_blob_ref_migrates_v1_to_split_to_v1_canonically() {
    let key = encode_row_key(210, 1);
    let blob_ref = BlobRef::new(0x1020_3040_5060_7080, 0x1122_3344, 0x5566, 0x7788);
    let legacy = legacy_padded_blob_value(b"legacy-meta", 42, blob_ref);
    assert_eq!(Value::decode(&legacy).get_value().len(), 24);

    let source = build_sst::<BlockV1Builder>(114, &[(key.clone(), legacy)]);
    let split = rewrite_tables::<SplitColumnsBlockBuilder>(115, std::slice::from_ref(&source));
    let canonical_v1 = rewrite_tables::<BlockV1Builder>(116, std::slice::from_ref(&split));
    assert_eq!(source.data_block_format(), BlockV1Builder::FORMAT);
    assert_eq!(split.data_block_format(), SplitColumnsBlockBuilder::FORMAT);
    assert_eq!(canonical_v1.data_block_format(), BlockV1Builder::FORMAT);

    for (table, expected_payload_len) in [(&source, 24), (&split, 20), (&canonical_v1, 20)] {
        let mut iter = table.new_iterator(false, false);
        iter.seek(InnerKey::from_inner_buf(&key)).unwrap();
        assert!(iter.valid());
        assert_eq!(iter.key().to_vec(), key);
        let value = iter.value();
        assert!(value.is_blob_ref());
        assert_eq!(value.version, 42);
        assert_eq!(value.user_meta(), b"legacy-meta");
        assert_eq!(value.get_value().len(), expected_payload_len);
        assert_eq!(value.get_blob_ref(), blob_ref);

        let mut owner = Vec::new();
        let value = table
            .get(
                InnerKey::from_inner_buf(&key),
                u64::MAX,
                farmhash::fingerprint64(&key),
                &mut owner,
                1,
            )
            .unwrap();
        assert!(value.is_blob_ref());
        assert_eq!(value.version, 42);
        assert_eq!(value.user_meta(), b"legacy-meta");
        assert_eq!(value.get_value().len(), expected_payload_len);
        assert_eq!(value.get_blob_ref(), blob_ref);
    }
}

#[test]
fn mixed_v1_and_split_inputs_rewrite_to_the_selected_output_format() {
    let row_v1 = encode_row_v1_value(1, b"legacy");
    let row_v2 = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(vec![b'x'; 64])),
    )]);
    let v1_rows = vec![
        (b"a".to_vec(), encoded_value(0, b"v1", 9, &row_v1)),
        (b"same".to_vec(), encoded_value(0, b"v1", 8, &row_v1)),
    ];
    let split_rows = vec![
        (b"b".to_vec(), encoded_value(0, b"split", 7, &row_v2)),
        (b"same".to_vec(), encoded_value(0, b"split", 6, &row_v2)),
    ];
    let v1 = build_sst::<BlockV1Builder>(101, &v1_rows);
    let split = build_split_sst(102, &split_rows);
    assert_eq!(v1.data_block_format(), BlockFormat::BlockV1);
    assert_eq!(split.data_block_format(), BlockFormat::SplitColumnsBlock);

    let expected = vec![
        (b"a".to_vec(), 9, row_v1.clone()),
        (b"b".to_vec(), 7, row_v2.clone()),
        (b"same".to_vec(), 8, row_v1.clone()),
        (b"same".to_vec(), 6, row_v2.clone()),
    ];
    let split_output =
        rewrite_tables::<SplitColumnsBlockBuilder>(103, &[v1.clone(), split.clone()]);
    assert_eq!(
        split_output.data_block_format(),
        BlockFormat::SplitColumnsBlock
    );
    assert_eq!(collect_sst_rows(&split_output), expected);

    let v1_output = rewrite_tables::<BlockV1Builder>(104, &[v1, split]);
    assert_eq!(v1_output.data_block_format(), BlockFormat::BlockV1);
    assert_eq!(collect_sst_rows(&v1_output), expected);
}

fn sparse_benchmark_value(index: usize, column_id: i64) -> ScalarValue {
    // Mix all row and column bits so column grouping does not create
    // repeated byte lanes that unrealistically favor LZ4.
    let mut value = ((index as u64) << 32) | column_id as u64;
    value = value.wrapping_add(0x9e37_79b9_7f4a_7c15);
    value = (value ^ (value >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^= value >> 31;
    ScalarValue::Bytes(Some(value.to_le_bytes().to_vec()))
}

/// Diagnostic lookup benchmark; these forced layouts are not compression
/// samples. Run in release mode to compare cell access with RowV2 rebuilding.
#[cfg(target_os = "linux")]
#[test]
#[ignore = "manual direct-cell lookup CPU comparison"]
fn benchmark_split_row_view_inline_lookup() -> Result<(), &'static str> {
    use std::{hint::black_box, time::Duration};

    const REPETITIONS: usize = 16;

    #[derive(Clone, Copy)]
    enum Values {
        Integer,
        FixedBytes,
        VariableBytes,
    }

    if cfg!(debug_assertions) {
        return Err("run this benchmark with --release");
    }

    fn cpu_now() -> Duration {
        let mut timestamp = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: clock_gettime writes one valid timespec on this thread.
        let result = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut timestamp) };
        assert_eq!(result, 0);
        Duration::new(timestamp.tv_sec as u64, timestamp.tv_nsec as u32)
    }

    fn checksum_cell(cell: RowCell<'_>) -> u64 {
        match cell {
            RowCell::Missing => 1,
            RowCell::Null => 2,
            RowCell::Value(bytes) => bytes.iter().fold(3u64, |sum, byte| {
                sum.wrapping_mul(31).wrapping_add(u64::from(*byte))
            }),
        }
    }

    fn scan(iter: &mut SplitColumnsBlockIterator, projection: &[i64], direct: bool) -> u64 {
        let mut checksum = 0u64;
        let mut scratch = Vec::new();
        iter.seek_to_first();
        while iter.error().is_none() {
            if direct {
                let RowValue::Columns(row) = iter.row_value(0).unwrap().value else {
                    panic!("forced Hybrid layout must return a row view");
                };
                for &id in black_box(projection) {
                    checksum = checksum.wrapping_add(checksum_cell(black_box(
                        row.cell(id, &mut scratch).unwrap(),
                    )));
                }
            } else {
                let value = iter.value();
                let row = RowSlice::from_bytes(value.get_value()).unwrap();
                for &id in black_box(projection) {
                    let cell = if let Some(bytes) = row.get(id).unwrap() {
                        RowCell::Value(bytes)
                    } else if row.search_in_null_ids(id) {
                        RowCell::Null
                    } else {
                        RowCell::Missing
                    };
                    checksum = checksum.wrapping_add(checksum_cell(black_box(cell)));
                }
            }
            iter.next();
        }
        black_box(checksum)
    }

    fn sample(
        iter: &mut SplitColumnsBlockIterator,
        projection: &[i64],
        direct: bool,
        expected_checksum: u64,
    ) -> Duration {
        let started = cpu_now();
        let mut checksum = 0u64;
        for _ in 0..REPETITIONS {
            checksum = checksum.wrapping_add(scan(iter, projection, direct));
        }
        let duration = cpu_now() - started;
        assert_eq!(checksum, expected_checksum.wrapping_mul(REPETITIONS as u64));
        duration
    }

    fn sample_cold(
        body: &Bytes,
        projection: &[i64],
        direct: bool,
        expected_checksum: u64,
    ) -> Duration {
        let started = cpu_now();
        let mut checksum = 0u64;
        for _ in 0..REPETITIONS {
            // Both paths open the same uncompressed body. A new iterator
            // includes the first construction of query-owned field indexes.
            let mut iter = open_block_iterator(body.clone());
            checksum = checksum.wrapping_add(scan(&mut iter, projection, direct));
        }
        let duration = cpu_now() - started;
        assert_eq!(checksum, expected_checksum.wrapping_mul(REPETITIONS as u64));
        duration
    }

    println!(
        "case,rows,selected_columns,projected_columns,block_bytes,legacy_ns_per_row,direct_ns_per_row,direct_ratio,legacy_cold_ns_per_row,direct_cold_ns_per_row,direct_cold_ratio,checksum"
    );
    for (name, row_count, column_count, sparse, selected_count, values) in [
        ("dense_inline", 8, 1000, false, 0, Values::Integer),
        ("dense_mixed", 8, 1000, false, 500, Values::Integer),
        ("sparse_inline", 8, 1000, true, 0, Values::Integer),
        ("fixed_columns", 8, 1000, false, 1000, Values::FixedBytes),
        (
            "variable_columns",
            8,
            1000,
            false,
            1000,
            Values::VariableBytes,
        ),
        ("fixed_columns", 8, 128, false, 128, Values::FixedBytes),
        (
            "variable_columns",
            8,
            128,
            false,
            128,
            Values::VariableBytes,
        ),
        ("fixed_columns", 32, 128, false, 128, Values::FixedBytes),
        (
            "variable_columns",
            32,
            128,
            false,
            128,
            Values::VariableBytes,
        ),
        ("fixed_columns", 128, 128, false, 128, Values::FixedBytes),
        (
            "variable_columns",
            128,
            128,
            false,
            128,
            Values::VariableBytes,
        ),
    ] {
        let rows = (0..row_count)
            .map(|row| {
                let mut ids = if sparse {
                    (0..10)
                        .map(|slot| (row * 17 + slot * 97) % column_count + 1)
                        .collect::<Vec<_>>()
                } else {
                    (1..=column_count).collect()
                };
                ids.sort_unstable();
                let cells = ids
                    .into_iter()
                    .map(|id| {
                        let value = match values {
                            Values::Integer => ScalarValue::Int(Some(
                                (1i64 << 50) + (row * column_count + id) as i64,
                            )),
                            Values::FixedBytes | Values::VariableBytes => {
                                // Distinct structured values prevent constant or
                                // dictionary encoding from masking offset work.
                                let mut value = format!("T{row:04}C{id:04}").into_bytes();
                                let length = match values {
                                    Values::VariableBytes => 12 + (row * 7 + id * 3) % 17,
                                    _ => 20,
                                };
                                value.resize(length, b'x');
                                ScalarValue::Bytes(Some(value))
                            }
                        };
                        Column::new(id as i64, value)
                    })
                    .collect();
                let value = encode_row(cells);
                (
                    encode_row_key(316, row as i64),
                    encoded_value(0, &[], 1, &value),
                )
            })
            .collect::<Vec<_>>();
        let selected = (1..=selected_count).collect::<Vec<u32>>();
        let body = if selected_count as usize == column_count {
            let mut builder = SplitColumnsBlockBuilder::new();
            builder.force_columns_only_for_test();
            for (key, value) in &rows {
                builder.add_entry(key, Value::decode(value), None);
            }
            let mut body = Vec::new();
            builder.finish_into(&mut body).unwrap();
            let expected_encoding = match values {
                Values::FixedBytes => RowV2ColumnValueEncoding::FixedWidth,
                Values::VariableBytes => RowV2ColumnValueEncoding::Offset16,
                Values::Integer => unreachable!(),
            };
            assert_eq!(
                column_value_encodings(&body),
                vec![expected_encoding; column_count]
            );
            Bytes::from(body)
        } else {
            Bytes::from(build_block_with_implicit_columns(&rows, &selected))
        };
        let mut legacy = open_block_iterator(body.clone());
        let mut direct = open_block_iterator(body.clone());
        for projected_count in [10, column_count] {
            // This permutation covers all IDs for a full projection and does
            // not assume callers request fields in increasing ID order.
            let projection = (0..projected_count)
                .map(|slot| ((slot * 97) % column_count + 1) as i64)
                .collect::<Vec<_>>();
            let checksum = scan(&mut legacy, &projection, false);
            assert_eq!(scan(&mut direct, &projection, true), checksum);
            let mut legacy_times = Vec::new();
            let mut direct_times = Vec::new();
            let mut legacy_cold_times = Vec::new();
            let mut direct_cold_times = Vec::new();
            for sample_index in 0..3 {
                if sample_index % 2 == 0 {
                    legacy_times.push(sample(&mut legacy, &projection, false, checksum));
                    direct_times.push(sample(&mut direct, &projection, true, checksum));
                    legacy_cold_times.push(sample_cold(&body, &projection, false, checksum));
                    direct_cold_times.push(sample_cold(&body, &projection, true, checksum));
                } else {
                    direct_times.push(sample(&mut direct, &projection, true, checksum));
                    legacy_times.push(sample(&mut legacy, &projection, false, checksum));
                    direct_cold_times.push(sample_cold(&body, &projection, true, checksum));
                    legacy_cold_times.push(sample_cold(&body, &projection, false, checksum));
                }
            }
            legacy_times.sort_unstable();
            direct_times.sort_unstable();
            legacy_cold_times.sort_unstable();
            direct_cold_times.sort_unstable();
            let denominator = (REPETITIONS * row_count) as f64;
            let legacy_ns = legacy_times[1].as_nanos() as f64 / denominator;
            let direct_ns = direct_times[1].as_nanos() as f64 / denominator;
            let legacy_cold_ns = legacy_cold_times[1].as_nanos() as f64 / denominator;
            let direct_cold_ns = direct_cold_times[1].as_nanos() as f64 / denominator;
            println!(
                "{name},{row_count},{selected_count},{projected_count},{},{legacy_ns:.1},{direct_ns:.1},{:.3},{legacy_cold_ns:.1},{direct_cold_ns:.1},{:.3},{checksum}",
                body.len(),
                direct_ns / legacy_ns,
                direct_cold_ns / legacy_cold_ns,
            );
        }
    }
    Ok(())
}

fn scattered_sparse_benchmark_rows(row_count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..row_count)
        .map(|index| {
            let mut column_ids = (0..10)
                .map(|slot| ((index * 17 + slot * 97) % 1000 + 1) as i64)
                .collect::<Vec<_>>();
            column_ids.sort_unstable();
            let columns = column_ids
                .into_iter()
                .map(|column_id| Column::new(column_id, sparse_benchmark_value(index, column_id)))
                .collect();
            let row = encode_row(columns);
            (
                encode_row_key(301, index as i64 + 1),
                encoded_value(0, &[], 1, &row),
            )
        })
        .collect()
}

/// Run with `cargo test -p kvengine --lib benchmark_split_sst_formats
/// --features testexport -- --ignored --nocapture` to compare complete LZ4 and
/// Zstd3 SST files. Set `CSE_SPLIT_BENCH_CASE=mixed-repeated-random` to run
/// only that case. The add loop includes block rotations; read samples reuse
/// each opened SST with `BlockCache::None`. Set
/// `CSE_SPLIT_BENCH_REPEAT16_VALUES` to a file of 1,024 consecutive 16-byte
/// values to compare the exact input from the single-column ordering probe.
#[test]
#[ignore = "manual compressed SST size and read-time comparison"]
fn benchmark_split_sst_formats() {
    use std::time::{Duration, Instant};

    const ROW_COUNT: usize = 1024;
    const BLOCK_SIZE: usize = 64 * 1024;
    const FILE_ID: u64 = 601;
    const PROBE_COUNT: usize = 128;
    const SAMPLES: usize = 5;
    let case_filter = std::env::var("CSE_SPLIT_BENCH_CASE").ok();

    fn build_v1(
        rows: &[(Vec<u8>, Vec<u8>)],
        compression_type: u8,
        compression_level: i32,
    ) -> (Vec<u8>, Duration, Duration) {
        let mut builder = BuilderImpl::<BlockV1Builder>::new_with_block_builder(
            FILE_ID,
            BLOCK_SIZE,
            compression_type,
            compression_level,
            ChecksumType::Crc32c,
            None,
        );
        let add_start = Instant::now();
        for (key, value) in rows {
            builder
                .add(InnerKey::from_inner_buf(key), &Value::decode(value), None)
                .unwrap();
        }
        let add_time = add_start.elapsed();
        let mut bytes = Vec::with_capacity(builder.estimated_size());
        let finish_start = Instant::now();
        builder.finish(0, &mut bytes).unwrap();
        (bytes, add_time, finish_start.elapsed())
    }

    fn build_split(
        rows: &[(Vec<u8>, Vec<u8>)],
        compression_type: u8,
        compression_level: i32,
        force_rows_only: bool,
    ) -> (Vec<u8>, Duration, Duration) {
        let mut builder = BuilderImpl::<SplitColumnsBlockBuilder>::new_with_block_builder(
            FILE_ID,
            BLOCK_SIZE,
            compression_type,
            compression_level,
            ChecksumType::Crc32c,
            None,
        );
        if force_rows_only {
            builder.force_rows_only_for_test();
        }
        let add_start = Instant::now();
        for (key, value) in rows {
            builder
                .add_split_columns(InnerKey::from_inner_buf(key), &Value::decode(value), None)
                .unwrap();
        }
        let add_time = add_start.elapsed();
        let mut bytes = Vec::with_capacity(builder.estimated_size());
        let finish_start = Instant::now();
        builder.finish(0, &mut bytes).unwrap();
        (bytes, add_time, finish_start.elapsed())
    }

    fn measure(
        rows: &[(Vec<u8>, Vec<u8>)],
        build: impl Fn(&[(Vec<u8>, Vec<u8>)]) -> (Vec<u8>, Duration, Duration),
    ) -> (Vec<u8>, Duration, Duration) {
        let warmup_bytes = build(rows).0;
        let mut add_samples = Vec::with_capacity(SAMPLES);
        let mut finish_samples = Vec::with_capacity(SAMPLES);
        for _ in 0..SAMPLES {
            let (bytes, add_time, finish_time) = build(rows);
            assert_eq!(bytes.len(), warmup_bytes.len());
            add_samples.push(add_time);
            finish_samples.push(finish_time);
        }
        add_samples.sort_unstable();
        finish_samples.sort_unstable();
        (
            warmup_bytes,
            add_samples[SAMPLES / 2],
            finish_samples[SAMPLES / 2],
        )
    }

    fn median_read(mut read: impl FnMut()) -> Duration {
        read();
        let mut samples = Vec::with_capacity(SAMPLES);
        for _ in 0..SAMPLES {
            let start = Instant::now();
            read();
            samples.push(start.elapsed());
        }
        samples.sort_unstable();
        samples[SAMPLES / 2]
    }

    fn measure_reads(
        table: &SsTable,
        rows: &[(Vec<u8>, Vec<u8>)],
        expected_values: &[Vec<u8>],
        probes: &[(usize, u64)],
    ) -> (Duration, Duration) {
        let point_get = median_read(|| {
            let mut owner = Vec::new();
            for &(index, key_hash) in probes {
                let key = &rows[index].0;
                owner.clear();
                let value = table
                    .get(
                        InnerKey::from_inner_buf(key),
                        u64::MAX,
                        key_hash,
                        &mut owner,
                        1,
                    )
                    .unwrap();
                assert_eq!(value.get_value(), expected_values[index].as_slice());
            }
        });
        let full_scan = median_read(|| {
            let mut iter = table.new_iterator(false, false);
            iter.rewind().unwrap();
            for (index, (key, _)) in rows.iter().enumerate() {
                assert!(iter.valid());
                assert_eq!(iter.key(), InnerKey::from_inner_buf(key));
                assert_eq!(iter.value().get_value(), expected_values[index].as_slice());
                iter.next().unwrap();
            }
            assert!(!iter.valid());
        });
        (point_get, full_scan)
    }

    fn count_split_block_layouts(table: &SsTable) -> [usize; 4] {
        // Raw, column-only Hybrid, row-only Hybrid, mixed Hybrid.
        let mut counts = [0; 4];
        let index = table.try_load_index(false).unwrap();
        let mut block_buf = Vec::new();
        let mut decryption_buf = Vec::new();
        for block_index in 0..index.num_blocks() {
            let body = table
                .load_block(
                    &index,
                    block_index,
                    &mut block_buf,
                    &mut decryption_buf,
                    false,
                )
                .unwrap();
            let layout = match body[HEADER_BLOCK_MODE_OFFSET] {
                mode if mode == BlockMode::Raw as u8 => 0,
                mode if mode == BlockMode::Hybrid as u8 => {
                    let (column_count, row_end_width) = hybrid_layout(body.as_ref());
                    match (column_count > 0, row_end_width > 0) {
                        (true, false) => 1,
                        (false, true) => 2,
                        (true, true) => 3,
                        (false, false) => panic!("Hybrid has no transformed section"),
                    }
                }
                _ => panic!("unknown block mode"),
            };
            counts[layout] += 1;
        }
        counts
    }

    fn split_block_frames(table: &SsTable) -> Vec<(usize, usize, BlockMode)> {
        let index = table.try_load_index(false).unwrap();
        let data_end = table.footer().data_len();
        let mut block_buf = Vec::new();
        let mut decryption_buf = Vec::new();
        (0..index.num_blocks())
            .map(|block_index| {
                let start = index.get_block_addr(block_index).curr_off as usize;
                let end = if block_index + 1 == index.num_blocks() {
                    data_end
                } else {
                    index.get_block_addr(block_index + 1).curr_off as usize
                };
                let encoded_frame_len = end.checked_sub(start + 4).unwrap();
                let body = table
                    .load_block(
                        &index,
                        block_index,
                        &mut block_buf,
                        &mut decryption_buf,
                        false,
                    )
                    .unwrap();
                let view = SplitColumnsBlockView::open(body).unwrap();
                (view.body_len(), encoded_frame_len, view.block_mode())
            })
            .collect()
    }

    let fixed = (0..ROW_COUNT)
        .map(|index| {
            let columns = (1..=10)
                .map(|column_id| Column::new(column_id, sparse_benchmark_value(index, column_id)))
                .collect();
            let row = encode_row(columns);
            (
                encode_row_key(300, index as i64 + 1),
                encoded_value(0, &[], 1, &row),
            )
        })
        .collect::<Vec<_>>();

    let scattered = scattered_sparse_benchmark_rows(ROW_COUNT);

    let explicit_null =
        (0..ROW_COUNT)
            .map(|index| {
                let mut columns = Vec::with_capacity(1000);
                columns.extend((1..=10).map(|column_id| {
                    Column::new(column_id, sparse_benchmark_value(index, column_id))
                }));
                columns.extend(
                    (11..=1000).map(|column_id| Column::new(column_id, ScalarValue::Bytes(None))),
                );
                let row = encode_row(columns);
                (
                    encode_row_key(302, index as i64 + 1),
                    encoded_value(0, &[], 1, &row),
                )
            })
            .collect::<Vec<_>>();

    let mixed_short_tables = (0..ROW_COUNT)
        .map(|index| {
            let table = index / 8;
            let mut payload = vec![(table % 251) as u8; 64];
            payload[..8].copy_from_slice(&(index as u64).to_le_bytes());
            let row = encode_row(vec![Column::new(1, ScalarValue::Bytes(Some(payload)))]);
            (
                encode_row_key(1000 + table as i64, (index % 8) as i64 + 1),
                encoded_value(0, &[], 1, &row),
            )
        })
        .collect::<Vec<_>>();

    let repeated_random_16_values =
        if let Some(path) = std::env::var_os("CSE_SPLIT_BENCH_REPEAT16_VALUES") {
            let bytes = std::fs::read(path).unwrap();
            assert_eq!(bytes.len(), ROW_COUNT * 16);
            bytes
                .chunks_exact(16)
                .map(<[u8]>::to_vec)
                .collect::<Vec<_>>()
        } else {
            // Keep the 16 repeated values evenly distributed, then shuffle their row order.
            let values = (1..=16)
                .map(|id| mixed_column_value(0, id, 16))
                .collect::<Vec<_>>();
            let mut value_ids = (0..ROW_COUNT).map(|index| index % 16).collect::<Vec<_>>();
            let mut state = 0x0c5e_6245_u64;
            for last in (1..ROW_COUNT).rev() {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                value_ids.swap(last, (state as usize) % (last + 1));
            }
            value_ids
                .into_iter()
                .map(|value_id| values[value_id].clone())
                .collect::<Vec<_>>()
        };
    let repeated_random_16 = repeated_random_16_values
        .into_iter()
        .enumerate()
        .map(|(index, value)| {
            let row = encode_row(vec![Column::new(1, ScalarValue::Bytes(Some(value)))]);
            (
                encode_row_key(312, index as i64 + 1),
                encoded_value(0, &[], 1, &row),
            )
        })
        .collect::<Vec<_>>();

    for (name, rows) in [
        ("fixed-column", fixed),
        ("scattered-column", scattered),
        ("explicit-NULL", explicit_null),
        ("mixed-short-table", mixed_short_tables),
        ("random-repeat-16-single-column", repeated_random_16),
        (
            "mixed-repeated-random",
            rows_with_repeated_and_random_columns(ROW_COUNT),
        ),
    ] {
        if case_filter.as_deref().is_some_and(|filter| filter != name) {
            continue;
        }
        let expected_values = rows
            .iter()
            .map(|(_, value)| Value::decode(value).get_value().to_vec())
            .collect::<Vec<_>>();
        let probes = (0..PROBE_COUNT)
            .map(|sample| {
                let index = sample * rows.len() / PROBE_COUNT;
                (index, farmhash::fingerprint64(&rows[index].0))
            })
            .collect::<Vec<_>>();

        for (codec_name, compression_type, compression_level) in
            [("LZ4", LZ4_COMPRESSION, 0), ("Zstd3", ZSTD_COMPRESSION, 3)]
        {
            let (v1_bytes, v1_add, v1_finish) = measure(&rows, |rows| {
                build_v1(rows, compression_type, compression_level)
            });
            let v1_size = v1_bytes.len();
            let v1_table = open_in_memory_sst(FILE_ID, v1_bytes);
            let (v1_point, v1_scan) = measure_reads(&v1_table, &rows, &expected_values, &probes);
            let v1_blocks = v1_table.try_load_index(false).unwrap().num_blocks();

            let (default_bytes, default_add, default_finish) = measure(&rows, |rows| {
                build_split(rows, compression_type, compression_level, false)
            });
            let default_size = default_bytes.len();
            let default_table = open_in_memory_sst(FILE_ID, default_bytes);
            let (default_point, default_scan) =
                measure_reads(&default_table, &rows, &expected_values, &probes);
            let default_modes = count_split_block_layouts(&default_table);
            let default_blocks: usize = default_modes.iter().sum();
            if name == "random-repeat-16-single-column" {
                assert_eq!(default_modes, [0, 1, 0, 0]);
                let index = default_table.try_load_index(false).unwrap();
                let mut block_buf = Vec::new();
                let mut decryption_buf = Vec::new();
                let body = default_table
                    .load_block(&index, 0, &mut block_buf, &mut decryption_buf, false)
                    .unwrap();
                assert_eq!(
                    column_value_encodings(body.as_ref()),
                    vec![RowV2ColumnValueEncoding::Dictionary]
                );
            }

            println!(
                "{name} {codec_name} rows={} BlockV1/Split bytes={v1_size}/{default_size} \
                 blocks={v1_blocks}/{default_blocks} add={v1_add:?}/{default_add:?} \
                 finish={v1_finish:?}/{default_finish:?} point_128={v1_point:?}/{default_point:?} \
                 scan={v1_scan:?}/{default_scan:?} layouts_raw_col_row_mixed={default_modes:?}",
                rows.len(),
            );
            if name == "random-repeat-16-single-column" {
                let (row_only_bytes, ..) =
                    build_split(&rows, compression_type, compression_level, true);
                let row_only_size = row_only_bytes.len();
                let row_only_table = open_in_memory_sst(FILE_ID, row_only_bytes);
                assert_eq!(count_split_block_layouts(&row_only_table), [0, 0, 1, 0]);
                measure_reads(&row_only_table, &rows, &expected_values, &probes);
                println!("{name}: {codec_name} forced row-only Hybrid SST bytes={row_only_size}");
            }
            if name == "mixed-repeated-random" {
                println!(
                    "{name} {codec_name} block frames (uncompressed_body_len, encoded_frame_len, mode): Split={:?}",
                    split_block_frames(&default_table),
                );
            }
        }
    }
}

/// Compare complete SSTs for the scattered 10-of-1000 fixture used by
/// `benchmark_split_sst_formats`, including the test-forced column layout.
#[test]
#[ignore = "manual sparse forced-column SST comparison"]
fn benchmark_scattered_sparse_forced_columns() {
    const FILE_ID: u64 = 601;
    const BLOCK_SIZE: usize = 64 * 1024;
    let rows = scattered_sparse_benchmark_rows(1024);
    let expected = rows
        .iter()
        .map(|(key, value)| {
            let value = Value::decode(value);
            (key.clone(), value.version, value.get_value().to_vec())
        })
        .collect::<Vec<_>>();

    fn split_layouts(table: &SsTable) -> [usize; 4] {
        // Raw, column-only Hybrid, row-only Hybrid, mixed Hybrid.
        let mut layouts = [0; 4];
        let index = table.try_load_index(false).unwrap();
        let mut block_buf = Vec::new();
        let mut decryption_buf = Vec::new();
        for block_index in 0..index.num_blocks() {
            let body = table
                .load_block(
                    &index,
                    block_index,
                    &mut block_buf,
                    &mut decryption_buf,
                    false,
                )
                .unwrap();
            let layout = match body[HEADER_BLOCK_MODE_OFFSET] {
                mode if mode == BlockMode::Raw as u8 => 0,
                mode if mode == BlockMode::Hybrid as u8 => {
                    let (column_count, row_end_width) = hybrid_layout(body.as_ref());
                    match (column_count > 0, row_end_width > 0) {
                        (true, false) => 1,
                        (false, true) => 2,
                        (true, true) => 3,
                        (false, false) => panic!("Hybrid has no transformed section"),
                    }
                }
                _ => panic!("unknown block mode"),
            };
            layouts[layout] += 1;
        }
        layouts
    }

    for (codec_name, compression_type, compression_level) in
        [("LZ4", LZ4_COMPRESSION, 0), ("Zstd3", ZSTD_COMPRESSION, 3)]
    {
        let mut v1_builder = BuilderImpl::<BlockV1Builder>::new_with_block_builder(
            FILE_ID,
            BLOCK_SIZE,
            compression_type,
            compression_level,
            ChecksumType::Crc32c,
            None,
        );
        for (key, value) in &rows {
            v1_builder
                .add(InnerKey::from_inner_buf(key), &Value::decode(value), None)
                .unwrap();
        }
        let mut v1_bytes = Vec::with_capacity(v1_builder.estimated_size());
        v1_builder.finish(0, &mut v1_bytes).unwrap();
        let v1_size = v1_bytes.len();
        let v1_table = open_in_memory_sst(FILE_ID, v1_bytes);
        assert_eq!(collect_sst_rows(&v1_table), expected);
        let v1_blocks = v1_table.try_load_index(false).unwrap().num_blocks();

        let auto_bytes = build_split_sst_bytes_with_compression(
            FILE_ID,
            BLOCK_SIZE,
            compression_type,
            compression_level,
            ChecksumType::Crc32c,
            &rows,
        );
        let auto_size = auto_bytes.len();
        let auto_table = open_in_memory_sst(FILE_ID, auto_bytes);
        assert_eq!(collect_sst_rows(&auto_table), expected);
        let auto_layouts = split_layouts(&auto_table);

        let mut forced_builder = BuilderImpl::<SplitColumnsBlockBuilder>::new_with_block_builder(
            FILE_ID,
            BLOCK_SIZE,
            compression_type,
            compression_level,
            ChecksumType::Crc32c,
            None,
        );
        forced_builder.force_columns_only_for_test();
        for (key, value) in &rows {
            forced_builder
                .add_split_columns(InnerKey::from_inner_buf(key), &Value::decode(value), None)
                .unwrap();
        }
        let mut forced_bytes = Vec::with_capacity(forced_builder.estimated_size());
        forced_builder.finish(0, &mut forced_bytes).unwrap();
        let forced_size = forced_bytes.len();
        let forced_table = open_in_memory_sst(FILE_ID, forced_bytes);
        assert_eq!(collect_sst_rows(&forced_table), expected);
        let forced_layouts = split_layouts(&forced_table);
        assert_eq!(forced_layouts, [0, forced_layouts[1], 0, 0]);
        assert!(forced_layouts[1] > 0);

        println!(
            "scattered-10-of-1000 {codec_name}: rows={} logical_input_bytes={} BlockV1={v1_size}B/{v1_blocks}blocks AutoSplit={auto_size}B/{auto_layouts:?} ForcedColumns={forced_size}B/{forced_layouts:?}",
            rows.len(),
            rows.iter()
                .map(|(key, value)| key.len() + value.len())
                .sum::<usize>(),
        );
    }
}

/// Compare row reconstruction after opening the same uncompressed block.
/// This excludes SST lookup, block decompression, and block-view opening.
#[test]
#[ignore = "manual hot-block RowV2 reconstruction comparison"]
fn benchmark_split_hot_block_row_reads() {
    use std::time::{Duration, Instant};

    const ROWS: usize = 191;
    const ROUNDS: usize = 30;
    const SAMPLES: usize = 7;

    fn median(mut run: impl FnMut()) -> Duration {
        run();
        let mut samples = Vec::with_capacity(SAMPLES);
        for _ in 0..SAMPLES {
            let start = Instant::now();
            run();
            samples.push(start.elapsed());
        }
        samples.sort_unstable();
        samples[SAMPLES / 2]
    }

    fn measure(view: &SplitColumnsBlockView, rows: &[(Vec<u8>, Vec<u8>)]) -> [Duration; 4] {
        let entries = (0..rows.len())
            .map(|row| view.row_entry(row).unwrap())
            .collect::<Vec<_>>();
        let user_metas = entries
            .iter()
            .map(|&entry| view.user_meta_for_entry(entry).unwrap())
            .collect::<Vec<_>>();
        let expected_rows = rows
            .iter()
            .map(|(_, encoded)| Value::decode(encoded).get_value().to_vec())
            .collect::<Vec<_>>();

        // Check complete Value bytes for point reads and RowV2 bytes for scans
        // outside the timed loop.
        let mut output = Vec::new();
        let mut buffer = RowV2MaterializationBuffer::default();
        for (row, &entry) in entries.iter().enumerate() {
            view.encode_value_for_point_get(entry, user_metas[row], &mut output, &mut buffer)
                .unwrap();
            assert_eq!(output.as_slice(), rows[row].1.as_slice());
            view.materialize_row_for_entry(entry, &mut buffer).unwrap();
            assert_eq!(buffer.value(), expected_rows[row].as_slice());
        }

        let point_fresh = median(|| {
            for _ in 0..ROUNDS {
                for (&entry, &user_meta) in entries.iter().zip(&user_metas) {
                    let mut output = Vec::new();
                    let mut buffer = RowV2MaterializationBuffer::default();
                    view.encode_value_for_point_get(entry, user_meta, &mut output, &mut buffer)
                        .unwrap();
                    std::hint::black_box(output.as_slice());
                }
            }
        });
        let point_reuse = median(|| {
            let mut output = Vec::new();
            let mut buffer = RowV2MaterializationBuffer::default();
            for _ in 0..ROUNDS {
                for (&entry, &user_meta) in entries.iter().zip(&user_metas) {
                    view.encode_value_for_point_get(entry, user_meta, &mut output, &mut buffer)
                        .unwrap();
                    std::hint::black_box(output.as_slice());
                }
            }
        });
        let scan_fresh = median(|| {
            for _ in 0..ROUNDS {
                for &entry in &entries {
                    let mut buffer = RowV2MaterializationBuffer::default();
                    view.materialize_row_for_entry(entry, &mut buffer).unwrap();
                    std::hint::black_box(buffer.value());
                }
            }
        });
        let scan_reuse = median(|| {
            let mut buffer = RowV2MaterializationBuffer::default();
            for _ in 0..ROUNDS {
                for &entry in &entries {
                    view.materialize_row_for_entry(entry, &mut buffer).unwrap();
                    std::hint::black_box(buffer.value());
                }
            }
        });
        [point_fresh, point_reuse, scan_fresh, scan_reuse]
    }

    let rows = rows_with_repeated_and_random_columns(ROWS);
    for (name, body) in [
        ("SplitDefaultLayouts", build_block(&rows)),
        (
            "SplitMixed",
            build_block_with_implicit_columns(&rows, &[1, 2]),
        ),
    ] {
        let body_bytes = body.len();
        let view = SplitColumnsBlockView::open(Bytes::from(body)).unwrap();
        let [point_fresh, point_reuse, scan_fresh, scan_reuse] = measure(&view, &rows);
        println!(
            "{name}: mode={:?}, rows={ROWS}, body_bytes={body_bytes}, rounds={ROUNDS}, median point_fresh={point_fresh:?}, point_reuse={point_reuse:?}, scan_fresh={scan_fresh:?}, scan_reuse={scan_reuse:?}",
            view.block_mode(),
        );
    }
}

fn check_sst_preserves_keyspace_like_user_prefix(format: BlockFormat) {
    // Only the outer API v2 prefix belongs to the keyspace. All user keys
    // share a second prefix that looks like a transaction keyspace ID.
    let outer: Vec<_> = (0..64u8)
        .map(|suffix| {
            let mut key = api_version::ApiV2::get_txn_keyspace_prefix(1);
            key.extend_from_slice(b"xabc");
            key.push(suffix);
            key
        })
        .collect();
    let keys: Vec<_> = outer
        .iter()
        .map(|key| InnerKey::from_outer_key(key))
        .collect();
    let mut builder = super::builder::FormatBuilder::new(
        format,
        991,
        256,
        NO_COMPRESSION,
        0,
        ChecksumType::Crc32c,
        None,
    );
    for &key in &keys {
        assert!(key.starts_with(b"xabc"));
        for version in [9, 3] {
            let value = encoded_value(0, &[], version, &key);
            builder.add(key, &Value::decode(&value), None).unwrap();
        }
    }
    let mut bytes = Vec::new();
    builder.finish(0, &mut bytes).unwrap();
    let table = open_in_memory_sst(991, bytes);
    assert_eq!(table.smallest(), keys[0]);
    assert_eq!(table.biggest(), *keys.last().unwrap());
    for index in [
        table.try_load_index(false).unwrap(),
        table.try_load_old_index(false).unwrap(),
    ] {
        assert!(index.num_blocks() > 1);
        assert_eq!(index.clone_block_key(0).as_ref(), keys[0]);
    }

    let mut scan = table.new_iterator(false, false);
    let mut seek = table.new_iterator(true, false);
    scan.rewind().unwrap();
    for &key in &keys {
        let hash = farmhash::fingerprint64(&key);
        let mut owner = Vec::new();
        for (read_ts, version) in [(9, 9), (8, 3)] {
            let value = table.get(key, read_ts, hash, &mut owner, 1).unwrap();
            assert_eq!(value.version, version);
            assert_eq!(value.get_value(), &*key);
        }
        assert!(table.get(key, 2, hash, &mut owner, 1).unwrap().is_empty());

        seek.seek(key).unwrap();
        assert!(seek.valid());
        assert_eq!(seek.key(), key);
        assert!(scan.valid());
        assert_eq!(scan.key(), key);
        assert_eq!(scan.version(), 9);
        assert!(scan.next_version().unwrap());
        assert_eq!(scan.key(), key);
        assert_eq!(scan.version(), 3);
        assert_eq!(scan.value().get_value(), &*key);
        assert!(!scan.next_version().unwrap());
        scan.next().unwrap();
    }
    assert!(!scan.valid());
}

#[test]
fn block_v1_preserves_keyspace_like_user_prefix() {
    check_sst_preserves_keyspace_like_user_prefix(BlockFormat::BlockV1);
}

#[test]
fn split_preserves_keyspace_like_user_prefix() {
    check_sst_preserves_keyspace_like_user_prefix(BlockFormat::SplitColumnsBlock);
}
