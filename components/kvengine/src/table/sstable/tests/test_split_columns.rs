// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Conformance tests for the SplitColumnsBlock wire.

use std::convert::TryFrom;

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use cloud_encryption::EncryptionState;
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
    cache_item::DataBlockHandle,
    split_columns_block_builder::SplitColumnsBlockBuilder,
    split_columns_block_codec::{
        BLOB_REF_WIRE_LEN, COLUMN_HAS_AUX, COLUMN_INLINE_VALUE, COLUMN_RANK_ENTRY_LEN,
        COLUMN_VALUE_SHIFT, HEADER_BLOB_REFS_OFFSET, HEADER_COLUMN_AREA_OFFSET,
        HEADER_COLUMN_DIRECTORY_OFFSET, HEADER_FLAGS_OFFSET, HEADER_KEY_END_WIDTH_OFFSET,
        HEADER_MAGIC_OFFSET, HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET, HEADER_RAW_VALUES_OFFSET,
        HEADER_ROW_AREA_OFFSET, HEADER_TABLE_DIRECTORY_OFFSET, HEADER_USER_META_MODE_OFFSET,
        HEADER_USER_METAS_OFFSET, HEADER_VERSION_WIDTH_OFFSET, RANK_CHECKPOINT_STRIDE,
        ROW_RANK_ENTRY_LEN, RecordKind, RowV2ColumnValueEncoding, SPLIT_COLUMNS_BLOCK_MAGIC,
        SplitColumnsBlockView, TABLE_COLUMN_AREA_START_OFFSET, TABLE_COLUMN_COUNT_OFFSET,
        TABLE_COLUMN_DIRECTORY_END_OFFSET, TABLE_COLUMN_DIRECTORY_START_OFFSET, TABLE_ENTRY_LEN,
        TABLE_RESERVED_OFFSET, USER_META_FIXED, USER_META_OFFSETS16,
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

fn open_block_iterator(body: Bytes) -> SplitColumnsBlockIterator {
    let block = DataBlockHandle::prepare(BlockFormat::SplitColumnsBlock, body).unwrap();
    SplitColumnsBlockIterator::attach(block).unwrap()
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
    iter.rewind();
    while iter.valid() {
        let key = iter.key();
        let value = iter.value();
        builder.add(key, &value, None).unwrap();
        iter.next_all_version();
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
    iter.rewind();
    while iter.valid() {
        let key = iter.key().to_vec();
        let value = iter.value();
        rows.push((key, value.version, value.get_value().to_vec()));
        iter.next_all_version();
    }
    rows
}

fn rows_with_constant_column(count: usize) -> Vec<(Vec<u8>, Vec<u8>)> {
    (0..count)
        .map(|index| {
            (
                format!("k-{index:04}").into_bytes(),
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

fn column_value_encodings(block: &[u8]) -> Vec<RowV2ColumnValueEncoding> {
    let table_directory = LittleEndian::read_u32(&block[HEADER_TABLE_DIRECTORY_OFFSET..]) as usize;
    let column_directory =
        LittleEndian::read_u32(&block[HEADER_COLUMN_DIRECTORY_OFFSET..]) as usize;
    let column_count =
        LittleEndian::read_u16(&block[table_directory + TABLE_COLUMN_COUNT_OFFSET..]) as usize;
    let directory_start =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_DIRECTORY_START_OFFSET..])
            as usize;
    let directory_end =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_DIRECTORY_END_OFFSET..])
            as usize;
    let directory = &block[column_directory + directory_start..column_directory + directory_end];
    let mut cursor = 0usize;
    let mut encodings = Vec::with_capacity(column_count);
    for _ in 0..column_count {
        read_var_u32(directory, &mut cursor);
        let tag = directory[cursor];
        cursor += 1;
        let encoding = match (tag & 0b0001_1100) >> COLUMN_VALUE_SHIFT {
            0 => RowV2ColumnValueEncoding::NoValues,
            1 => RowV2ColumnValueEncoding::FixedWidth,
            2 => RowV2ColumnValueEncoding::Offset16,
            3 => RowV2ColumnValueEncoding::Offset32,
            4 => RowV2ColumnValueEncoding::Constant,
            5 => RowV2ColumnValueEncoding::Dictionary,
            other => panic!("unknown value encoding {}", other),
        };
        encodings.push(encoding);
        read_var_u32(directory, &mut cursor);
        if tag & COLUMN_HAS_AUX != 0 {
            read_var_u32(directory, &mut cursor);
        }
        if tag & 0b0000_0011 == 2 {
            for _ in 0..2 {
                read_var_u32(directory, &mut cursor);
            }
        }
        let inline = tag & COLUMN_INLINE_VALUE != 0;
        if inline {
            let len = read_var_u32(directory, &mut cursor) as usize;
            cursor += len;
        } else if encoding != RowV2ColumnValueEncoding::NoValues {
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

    let table_directory = LittleEndian::read_u32(&block[HEADER_TABLE_DIRECTORY_OFFSET..]) as usize;
    let column_directory =
        LittleEndian::read_u32(&block[HEADER_COLUMN_DIRECTORY_OFFSET..]) as usize;
    let column_area = LittleEndian::read_u32(&block[HEADER_COLUMN_AREA_OFFSET..]) as usize;
    let directory_start =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_DIRECTORY_START_OFFSET..])
            as usize;
    let directory_end =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_DIRECTORY_END_OFFSET..])
            as usize;
    let area_start =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_AREA_START_OFFSET..]) as usize;
    let directory = &block[column_directory + directory_start..column_directory + directory_end];
    let mut cursor = 0;
    assert_eq!(read_var_u32(directory, &mut cursor), 1);
    let tag = directory[cursor];
    cursor += 1;
    assert_eq!(tag & 0b0000_0011, 0, "fixture must use AllValue");
    assert_eq!(tag & COLUMN_HAS_AUX, 0);
    assert_eq!(tag & COLUMN_INLINE_VALUE, 0);
    let value_count = read_var_u32(directory, &mut cursor) as usize;
    let value_stream_len = read_var_u32(directory, &mut cursor) as usize;
    assert_eq!(cursor, directory.len());
    let width = match expected_encoding {
        RowV2ColumnValueEncoding::Offset16 => 2,
        RowV2ColumnValueEncoding::Offset32 => 4,
        _ => panic!("expected an offset encoding"),
    };
    assert!(value_stream_len >= value_count * width);
    (column_area + area_start, value_count, width)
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
    let table_directory = LittleEndian::read_u32(&block[HEADER_TABLE_DIRECTORY_OFFSET..]) as usize;
    let column_directory =
        LittleEndian::read_u32(&block[HEADER_COLUMN_DIRECTORY_OFFSET..]) as usize;
    let column_area = LittleEndian::read_u32(&block[HEADER_COLUMN_AREA_OFFSET..]) as usize;
    let directory_start =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_DIRECTORY_START_OFFSET..])
            as usize;
    let directory_end =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_DIRECTORY_END_OFFSET..])
            as usize;
    let area_start =
        LittleEndian::read_u32(&block[table_directory + TABLE_COLUMN_AREA_START_OFFSET..]) as usize;
    let directory = &block[column_directory + directory_start..column_directory + directory_end];
    let mut cursor = 0;
    assert_eq!(read_var_u32(directory, &mut cursor), 1);
    let tag = directory[cursor];
    cursor += 1;
    assert_eq!(tag & 0b0000_0011, 2, "fixture must use bitmaps");
    assert_ne!(tag & COLUMN_HAS_AUX, 0);
    assert_eq!(tag & COLUMN_INLINE_VALUE, 0);
    assert_eq!(
        read_var_u32(directory, &mut cursor) as usize,
        expected_value_count
    );
    assert_eq!(read_var_u32(directory, &mut cursor), 8);
    let state_len = read_var_u32(directory, &mut cursor) as usize;
    let rank_len = read_var_u32(directory, &mut cursor) as usize;
    let _value_len = read_var_u32(directory, &mut cursor);
    assert_eq!(cursor, directory.len());
    assert!(state_len.is_multiple_of(2));
    let state_start = column_area + area_start;
    FirstColumnBitmapLayout {
        state_start,
        bitmap_bytes: state_len / 2,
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
    let checkpoint_offset = checkpoint.checked_mul(COLUMN_RANK_ENTRY_LEN).unwrap();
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
    (tags_end, raw_count, offset_width)
}

fn row_rank_checkpoint(block: &[u8], row_count: usize, checkpoint: usize) -> usize {
    let (offsets_start, raw_count, offset_width) = raw_value_offset_layout(block, row_count);
    offsets_start + raw_count * offset_width + checkpoint * ROW_RANK_ENTRY_LEN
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
    let index = table.load_index(false);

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
    let actual = table.get(
        InnerKey::from_inner_buf(key),
        read_version,
        farmhash::fingerprint64(key),
        &mut owner,
        1,
    );
    let expected_value = Value::decode(expected);
    assert_eq!(owner.as_slice(), expected);
    assert_eq!(actual.meta, expected_value.meta);
    assert_eq!(actual.version, expected_value.version);
    assert_eq!(actual.user_meta(), expected_value.user_meta());
    assert_eq!(actual.get_value(), expected_value.get_value());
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

    let body = build_block(&rows);
    assert_eq!(
        column_value_encodings(&body),
        vec![
            RowV2ColumnValueEncoding::Dictionary,
            RowV2ColumnValueEncoding::Offset16,
            RowV2ColumnValueEncoding::Offset32,
            RowV2ColumnValueEncoding::FixedWidth,
            RowV2ColumnValueEncoding::Constant,
            RowV2ColumnValueEncoding::NoValues,
        ]
    );
    let view = SplitColumnsBlockView::open(Bytes::from(body)).unwrap();
    assert_eq!(view.row_entry(0).unwrap().kind, RecordKind::RowV2Columns);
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
    let missing = table.get(
        InnerKey::from_inner_buf(&missing_key),
        u64::MAX,
        farmhash::fingerprint64(&missing_key),
        &mut owner,
        1,
    );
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
    let index = table.load_index(false);
    assert!(index.num_blocks() >= 3, "fixture must span several blocks");

    for (key, expected) in &rows {
        assert_split_point_get(&table, key, u64::MAX, expected);
    }

    let mut reverse = table.new_iterator(true, false);
    reverse.rewind();
    for (key, encoded) in rows.iter().rev() {
        assert!(reverse.valid());
        assert_eq!(&*reverse.key(), key.as_slice());
        let expected = Value::decode(encoded);
        let actual = reverse.value();
        assert_eq!(actual.version, expected.version);
        assert_eq!(actual.user_meta(), expected.user_meta());
        assert_eq!(actual.get_value(), expected.get_value());
        reverse.next_all_version();
    }
    assert!(!reverse.valid());

    let mut missing_keys = vec![encode_row_key(205, 1), encode_row_key(205, 193)];
    missing_keys.extend((0..95).map(|index| encode_row_key(205, index * 2 + 3)));
    for key in missing_keys {
        let mut owner = b"unchanged-on-exact-get-miss".to_vec();
        let missing = table.get(
            InnerKey::from_inner_buf(&key),
            u64::MAX,
            farmhash::fingerprint64(&key),
            &mut owner,
            1,
        );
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
            table.load_index(false).num_blocks() >= 3,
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
        table.load_old_index(false).num_blocks() >= 3,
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
        let missing = table.get(
            InnerKey::from_inner_buf(&key),
            2,
            farmhash::fingerprint64(&key),
            &mut owner,
            1,
        );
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
        table.load_old_index(false).num_blocks(),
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
fn split_sstable_point_get_fails_stop_on_corrupt_row_value() {
    let key = encode_row_key(204, 1);
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"selected-row".to_vec())),
    )]);
    let rows = vec![(key.clone(), encoded_value(0, b"meta", 9, &row))];
    let mut bytes = build_split_sst_bytes(107, 64 * 1024, ChecksumType::None, rows.as_slice());

    // The four-byte block checksum precedes the Split body. Corrupt only the
    // selected column descriptor: the SST, block header, index, and seek key
    // remain valid, so failure occurs while the selected value is rebuilt.
    let body_start = 4;
    assert_eq!(
        &bytes[body_start + HEADER_MAGIC_OFFSET
            ..body_start + HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()],
        SPLIT_COLUMNS_BLOCK_MAGIC
    );
    let column_directory =
        LittleEndian::read_u32(&bytes[body_start + HEADER_COLUMN_DIRECTORY_OFFSET..]) as usize;
    let column_id = body_start + column_directory;
    assert_eq!(bytes[column_id], 1, "fixture column id must use one byte");
    bytes[column_id + 1] |= 1 << 7;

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
        );
    }));
    assert!(
        result.is_err(),
        "corrupt selected RowV2 value was treated as a miss"
    );
}

#[test]
fn split_sstable_point_get_columnized_rows_have_no_raw_length_slot() {
    let key = encode_row_key(204, 2);
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"reconstructed-row".to_vec())),
    )]);
    let rows = vec![(key.clone(), encoded_value(0, b"meta", 9, &row))];
    let bytes = build_split_sst_bytes(108, 64 * 1024, ChecksumType::None, &rows);
    let body = &bytes[4..];
    let (_, raw_count, raw_offset_width) = raw_value_offset_layout(body, rows.len());
    assert_eq!(raw_count, 0);
    assert!(matches!(raw_offset_width, 2 | 4));
    let raw_values_offset = LittleEndian::read_u32(&body[HEADER_RAW_VALUES_OFFSET..]) as usize;
    let blob_refs_offset = LittleEndian::read_u32(&body[HEADER_BLOB_REFS_OFFSET..]) as usize;
    assert_eq!(raw_values_offset, blob_refs_offset);

    let table = open_in_memory_sst(108, bytes);
    let mut owner = Vec::new();
    let value = table.get(
        InnerKey::from_inner_buf(&key),
        u64::MAX,
        farmhash::fingerprint64(&key),
        &mut owner,
        1,
    );
    assert_eq!(value.get_value(), row);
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
        );
    }));
    assert!(result.is_err(), "corrupt rank bypassed the block checksum");
}

#[test]
fn split_trusts_in_range_nonzero_first_column_rank_without_checksum() {
    let rows = vec![
        (
            encode_row_key(208, 1),
            encoded_value(
                0,
                &[],
                1,
                &encode_row(vec![Column::new(1, ScalarValue::Bytes(None))]),
            ),
        ),
        (
            encode_row_key(208, 2),
            encoded_value(
                0,
                &[],
                2,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(1u64.to_le_bytes().to_vec())),
                )]),
            ),
        ),
        (
            encode_row_key(208, 3),
            encoded_value(
                0,
                &[],
                3,
                &encode_row(vec![Column::new(
                    1,
                    ScalarValue::Bytes(Some(2u64.to_le_bytes().to_vec())),
                )]),
            ),
        ),
    ];
    let mut bytes = build_split_sst_bytes(122, 64 * 1024, ChecksumType::None, &rows);
    let checkpoint = first_column_rank_checkpoint(&bytes[4..], 0, 2);
    let body = &mut bytes[4..];
    assert_eq!(LittleEndian::read_u32(&body[checkpoint..]), 0);

    // The non-zero rank is still in range for the selected NULL cell. Without
    // an outer checksum, trust it just as Block V1 trusts an in-range offset.
    LittleEndian::write_u32(&mut body[checkpoint..], 1);

    let table = open_in_memory_sst(122, bytes);
    assert_split_point_get(&table, &rows[0].0, u64::MAX, &rows[0].1);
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
    assert_eq!(LittleEndian::read_u32(&body[column_checkpoint..]), 64);

    // Neither checkpoint is selected while reading row zero. Corrupting both
    // must not turn block open or that unrelated point get into a full scan.
    LittleEndian::write_u32(&mut body[row_checkpoint..], u32::MAX);
    LittleEndian::write_u32(&mut body[column_checkpoint..], u32::MAX);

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
        );
    }));
    assert!(
        result.is_err(),
        "out-of-range row rank checkpoint was accepted"
    );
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
    corrupted_rank: u32,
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
    let stored = LittleEndian::read_u32(&body[offset..]);
    let expected = checkpoint
        .checked_mul(RANK_CHECKPOINT_STRIDE)
        .unwrap()
        .saturating_sub(1);
    assert_eq!(stored, u32::try_from(expected).unwrap());
    LittleEndian::write_u32(&mut body[offset..], corrupted_rank);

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
        );
    }));
    assert!(
        result.is_err(),
        "invalid column rank checkpoint was accepted"
    );
}

#[test]
fn split_sstable_point_get_rejects_invalid_column_rank_checkpoint_bounds() {
    assert_invalid_column_rank_checkpoint_fails(114, 66, 1, u32::MAX);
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
            let key = format!("row-{index:03}").into_bytes();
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
            let key = format!("boundary-key-{index:03}-{}", "x".repeat(index % 5)).into_bytes();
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
fn split_scans_across_state_and_offset_boundaries() {
    let rows: Vec<_> = (0..130usize)
        .map(|index| {
            let mut columns = Vec::with_capacity(2);
            if index == 64 {
                columns.push(Column::new(1, ScalarValue::Bytes(None)));
            } else if index != 63 {
                columns.push(Column::new(
                    1,
                    ScalarValue::Bytes(Some(vec![index as u8; 3 + index % 5])),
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
}

#[test]
fn split_scans_across_table_run_boundaries() {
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
fn split_rejects_corrupt_hybrid_column_ends() {
    for (expected_encoding, base_len) in [
        (RowV2ColumnValueEncoding::Offset16, 3usize),
        (RowV2ColumnValueEncoding::Offset32, 600usize),
    ] {
        let rows: Vec<_> = (0..129usize)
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
        assert_eq!(value_count, rows.len());
        assert_round_trip(&block, &rows);

        for (ordinal, byte) in [(63usize, 0u8), (127, 0), (64, u8::MAX), (128, u8::MAX)] {
            let mut corrupted = block.clone();
            for plane in 0..width {
                corrupted[stream_start + plane * value_count + ordinal] = byte;
            }
            let mut iter = open_block_iterator(Bytes::from(corrupted));
            iter.seek(InnerKey::from_inner_buf(&rows[ordinal].0));
            let rejected = iter.error().is_some()
                || std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| iter.value())).is_err();
            assert!(
                rejected,
                "{:?} ordinal {} was accepted",
                expected_encoding, ordinal,
            );
        }
    }
}

#[test]
fn split_columnizes_valid_row_v2_and_keeps_row_v1_raw_in_the_same_block() {
    let row_v1 = encode_row_v1_value(1, b"legacy-row");
    let row_v2 = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"row-v2".to_vec())),
    )]);
    let rows = vec![
        (b"row-v1".to_vec(), encoded_value(0, &[], 2, &row_v1)),
        (b"row-v2".to_vec(), encoded_value(0, &[], 1, &row_v2)),
    ];

    let block = build_block(&rows);
    let view = SplitColumnsBlockView::open(Bytes::from(block)).unwrap();
    assert_eq!(view.row_entry(0).unwrap().kind, RecordKind::RawValue);
    assert_eq!(view.row_entry(1).unwrap().kind, RecordKind::RowV2Columns);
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
    iter.seek(InnerKey::from_inner_buf(&key));
    assert!(iter.valid());
    assert_eq!(iter.key().to_vec(), key);
    assert_eq!(iter.value().get_value(), malformed);
    assert_split_point_get(&table, &rows[0].0, u64::MAX, &encoded);
}

#[test]
fn split_keeps_physical_table_runs_and_special_records_aligned() {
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
    // A tombstone and a blob reference occupy physical rows but never enter a
    // column's value ordinal stream.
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
}

#[test]
fn split_rank_checkpoints_cover_exact_stride_boundaries() {
    assert_eq!(ROW_RANK_ENTRY_LEN, 12);
    assert_eq!(COLUMN_RANK_ENTRY_LEN, 4);

    for row_count in [63, 64, 65, 128] {
        let rows = rows_with_constant_column(row_count);
        let block = build_block(&rows);
        assert_round_trip(&block, &rows);

        let row_area = LittleEndian::read_u32(&block[HEADER_ROW_AREA_OFFSET..]) as usize;
        let table_directory =
            LittleEndian::read_u32(&block[HEADER_TABLE_DIRECTORY_OFFSET..]) as usize;
        let key_width = usize::from(block[HEADER_KEY_END_WIDTH_OFFSET]);
        let version_width = usize::from(block[HEADER_VERSION_WIDTH_OFFSET]);
        let (raw_offsets_start, raw_count, raw_offset_width) =
            raw_value_offset_layout(&block, row_count);
        assert_eq!(
            raw_offsets_start,
            row_area + row_count * (key_width + version_width + 1)
        );
        let fixed_streams =
            row_count * (key_width + version_width + 1) + raw_count * raw_offset_width;
        assert_eq!(
            table_directory - row_area - fixed_streams,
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
        let value = if matches!(index, 5 | 75 | 135) {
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
                format!("old-{index:03}").into_bytes(),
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
    let values = dictionary_friendly_values();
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
        &mut bad_offsets[HEADER_COLUMN_DIRECTORY_OFFSET..],
        row_area.saturating_sub(1),
    );
    let _error = SplitColumnsBlockView::open(Bytes::from(bad_offsets)).unwrap_err();
}

#[test]
fn split_rejects_nonzero_table_reserved_bytes() {
    let row = encode_row(vec![Column::new(
        1,
        ScalarValue::Bytes(Some(b"value".to_vec())),
    )]);
    let mut block = build_block(&[(b"k".to_vec(), encoded_value(0, &[], 1, &row))]);
    let table_directory = LittleEndian::read_u32(&block[HEADER_TABLE_DIRECTORY_OFFSET..]) as usize;
    LittleEndian::write_u16(&mut block[table_directory + TABLE_RESERVED_OFFSET..], 1);

    let _error = SplitColumnsBlockView::open(Bytes::from(block)).unwrap_err();
    assert_eq!(TABLE_ENTRY_LEN, 36);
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
        iter.seek(InnerKey::from_inner_buf(&key));
        assert!(iter.valid());
        assert_eq!(iter.key().to_vec(), key);
        let value = iter.value();
        assert!(value.is_blob_ref());
        assert_eq!(value.version, 42);
        assert_eq!(value.user_meta(), b"legacy-meta");
        assert_eq!(value.get_value().len(), expected_payload_len);
        assert_eq!(value.get_blob_ref(), blob_ref);

        let mut owner = Vec::new();
        let value = table.get(
            InnerKey::from_inner_buf(&key),
            u64::MAX,
            farmhash::fingerprint64(&key),
            &mut owner,
            1,
        );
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
