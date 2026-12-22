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

use std::collections::BTreeMap;

use tidb_query_datatype::{
    codec::{
        data_type::ScalarValue,
        row::v2::encoder_for_test::{Column, RowEncoder},
    },
    expr::EvalContext,
};

use super::*;
use crate::table::sstable::split_columns_encoding::{
    CellSpan, append_row_rank_checkpoint, append_sparse_record, encode_bounded_ends_byte_planes,
    encode_byte_planes, encode_cumulative_value_ends_byte_planes, encode_dictionary_values,
    encode_key_ends_byte_planes, encode_states, hybrid_mode_parameter, put_var_u32,
};

// A valid inner key can itself start with bytes that look like an API V2
// keyspace.
const PREFIX: &[u8] = b"xabc";
const VERSION_BASE: u64 = 1 << 40;

fn header(mode: BlockMode, flags: u16, rows: usize) -> Vec<u8> {
    let mut body = vec![0; HEADER_LEN];
    body[..4].copy_from_slice(SPLIT_COLUMNS_BLOCK_MAGIC);
    LittleEndian::write_u16(&mut body[HEADER_FLAGS_OFFSET..], flags);
    LittleEndian::write_u32(&mut body[HEADER_ROW_COUNT_OFFSET..], rows as u32);
    body[HEADER_BLOCK_MODE_OFFSET] = mode as u8;
    LittleEndian::write_u32(
        &mut body[HEADER_COMMON_PREFIX_LEN_OFFSET..],
        PREFIX.len() as u32,
    );
    LittleEndian::write_u64(&mut body[HEADER_VERSION_BASE_OFFSET..], VERSION_BASE);
    body[HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET] = 2;
    body.extend_from_slice(PREFIX);
    mark(&mut body, HEADER_ROW_AREA_OFFSET);
    body
}

fn mark(body: &mut [u8], offset: usize) {
    let len = body.len() as u32;
    LittleEndian::write_u32(&mut body[offset..], len);
}

fn section_start(body: &[u8], offset: usize) -> usize {
    LittleEndian::read_u32(&body[offset..]) as usize
}

fn raw_suffix(row: usize) -> Vec<u8> {
    let mut key = vec![2 * row as u8];
    if row.is_multiple_of(2) {
        key.extend_from_slice(b"-suffix");
    }
    key
}

// Two BlobRefs and two tombstones leave exactly 64 raw values. The checkpoint
// for the last raw value therefore differs from the one for the last key.
const RAW_ROWS: usize = 68;

fn raw_block() -> Vec<u8> {
    let mut body = header(
        BlockMode::Raw,
        HAS_OLD_VERSIONS_FLAG | HAS_BLOB_REFS_FLAG | HAS_USER_METAS_FLAG,
        RAW_ROWS,
    );
    body[HEADER_KEY_END_WIDTH_OFFSET] = 2;
    body[HEADER_VERSION_WIDTH_OFFSET] = 2;
    body[HEADER_USER_META_MODE_OFFSET] = USER_META_OFFSETS16;
    let mut keys = Vec::new();
    let mut ends = Vec::new();
    let mut raw = Vec::new();
    let mut raw_ends = Vec::new();
    let mut tags = Vec::new();
    for row in 0..RAW_ROWS {
        keys.extend(raw_suffix(row));
        ends.push(keys.len() as u32);
        let tag = match row {
            0 | 64 => RecordKind::BlobRef as u8,
            1 | 65 => RecordKind::Tombstone as u8,
            _ => {
                raw.extend_from_slice(&[row as u8; 5]);
                raw_ends.push(raw.len() as u32);
                let mut tag = RecordKind::RawValue as u8;
                if matches!(row, 63 | 66) {
                    tag |= ROW_TAG_HAS_OLD_VERSION;
                }
                tag
            }
        };
        tags.push(tag);
    }
    encode_key_ends_byte_planes(&mut body, &ends, 2).unwrap();
    encode_byte_planes(&mut body, RAW_ROWS, 2, |row| Ok(257 * row as u64)).unwrap();
    body.extend(tags);
    encode_bounded_ends_byte_planes(&mut body, &raw_ends, 2).unwrap();
    append_row_rank_checkpoint(&mut body, [0, 0, 0]);
    append_row_rank_checkpoint(&mut body, [62, 1, 1]);

    mark(&mut body, HEADER_MODE_SECTION_1_OFFSET);
    mark(&mut body, HEADER_MODE_SECTION_2_OFFSET);
    mark(&mut body, HEADER_KEY_SUFFIXES_OFFSET);
    body.extend(keys);
    mark(&mut body, HEADER_OLD_VERSIONS_OFFSET);
    body.extend(101u64.to_le_bytes());
    body.extend(102u64.to_le_bytes());
    mark(&mut body, HEADER_USER_METAS_OFFSET);
    // Only odd rows have a byte of user metadata.
    for row in 0..RAW_ROWS {
        body.extend(((row as u16).div_ceil(2)).to_le_bytes());
    }
    body.extend((1..RAW_ROWS as u8).step_by(2));
    mark(&mut body, HEADER_RAW_VALUES_OFFSET);
    body.extend(raw);
    mark(&mut body, HEADER_BLOB_REFS_OFFSET);
    body.extend([b'a'; BLOB_REF_WIRE_LEN]);
    body.extend([b'b'; BLOB_REF_WIRE_LEN]);
    mark(&mut body, HEADER_BODY_LEN_OFFSET);
    body
}

#[test]
fn raw_navigation_preserves_sparse_metadata_and_payload_ordinals_across_checkpoints() {
    let view = SplitColumnsBlockView::open(raw_block().into()).unwrap();
    assert_eq!(view.common_prefix(), PREFIX);
    assert_eq!(view.row_count(), RAW_ROWS);
    assert_eq!(view.column_directory_memory_usage(), 0);
    // Rows 64–66 add one raw value, one BlobRef and one old-version link.
    assert_eq!(view.ranks_before(67).unwrap(), (63, 2, 2));
    for row in [0, 1, 2, 61, 62, 63, 64, 65, 66, 67] {
        let key = raw_suffix(row);
        let entry = view.lower_bound_row(&key).unwrap().unwrap();
        assert_eq!(entry.row, row);
        assert_eq!(view.key_suffix_for_entry(entry).unwrap(), key);
        assert_eq!(entry.version, VERSION_BASE + 257 * row as u64);
        let user_meta = view.user_meta_for_entry(entry).unwrap();
        if row.is_multiple_of(2) {
            assert!(user_meta.is_empty());
        } else {
            assert_eq!(user_meta, [row as u8]);
        }
        let old = match row {
            63 => Some(101),
            66 => Some(102),
            _ => None,
        };
        assert_eq!(view.old_version_for_entry(entry).unwrap(), old);
        match row {
            0 | 64 => {
                assert_eq!(entry.meta, BIT_BLOB_REF);
                let byte = if row == 0 { b'a' } else { b'b' };
                assert_eq!(view.blob_ref(entry).unwrap(), [byte; BLOB_REF_WIRE_LEN]);
            }
            1 | 65 => {
                assert_eq!(entry.meta, BIT_DELETE);
                view.raw_value(entry).unwrap_err();
            }
            _ => {
                assert_eq!(
                    entry.meta,
                    if old.is_some() {
                        BIT_HAS_OLD_VERSION
                    } else {
                        0
                    }
                );
                assert_eq!(view.raw_value(entry).unwrap(), [row as u8; 5]);
            }
        }
        if row > 0 {
            let prev = view.previous_row_entry(entry).unwrap();
            assert_eq!(
                view.key_suffix_for_entry(prev).unwrap(),
                raw_suffix(row - 1)
            );
            let next = view.next_row_entry(prev).unwrap();
            assert_eq!(view.key_suffix_for_entry(next).unwrap(), key);
            let gap = [key[0] - 1];
            assert_eq!(view.lower_bound_row(&gap).unwrap().unwrap().row, row);
        }
    }
    assert!(view.lower_bound_row(&[255]).unwrap().is_none());
}

#[test]
fn raw_lookup_checks_unknown_tag_bits_only_in_the_selected_stride() {
    let mut body = raw_block();
    let tags = section_start(&body, HEADER_ROW_AREA_OFFSET)
        + RAW_ROWS
            * usize::from(body[HEADER_KEY_END_WIDTH_OFFSET] + body[HEADER_VERSION_WIDTH_OFFSET]);
    // Keep the record kind intact. The invalid bit must survive later valid tags.
    body[tags + 17] |= 0x80;
    let view = SplitColumnsBlockView::open(body.into()).unwrap();
    let read = |row| view.raw_value(view.row_entry(row).unwrap());
    assert_eq!(read(16).unwrap(), [16; 5]);
    read(63).unwrap_err();
    assert_eq!(read(66).unwrap(), [66; 5]);
}

fn row_v2(columns: Vec<Column>) -> Vec<u8> {
    let mut bytes = Vec::new();
    bytes
        .write_row(&mut EvalContext::default(), columns)
        .unwrap();
    bytes
}

// The RowV2 test encoder supplies the expected bytes and summaries. The wire
// records and column streams below are assembled independently.
fn hybrid_block(
    expected: &[Vec<u8>],
    records: &[Vec<u8>],
    column_count: usize,
    directory: &[u8],
    column_area: &[u8],
) -> Vec<u8> {
    let rows = expected.len();
    let mut body = header(
        BlockMode::Hybrid,
        HAS_COLUMNS_FLAG | HAS_ROW_SUMMARIES_FLAG | HAS_USER_METAS_FLAG,
        rows,
    );
    body[HEADER_VERSION_WIDTH_OFFSET] = 1;
    body[HEADER_USER_META_MODE_OFFSET] = USER_META_FIXED;
    body[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET] = 4;
    body[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET] = 1;
    body.extend(0..rows as u8);
    body.extend(vec![RecordKind::RowV2Columns as u8; rows]);
    encode_byte_planes(&mut body, rows, 4, |i| Ok(expected[i].len() as u64)).unwrap();
    for row in expected {
        let non_nulls = LittleEndian::read_u16(&row[2..]);
        let nulls = LittleEndian::read_u16(&row[4..]);
        body.push((non_nulls + nulls) as u8);
    }
    for _ in (0..rows).step_by(RANK_CHECKPOINT_STRIDE) {
        append_row_rank_checkpoint(&mut body, [0; 3]);
    }

    let mut inline = Vec::new();
    let mut ends = Vec::new();
    for record in records {
        inline.extend_from_slice(record);
        ends.push(inline.len() as u32);
    }
    let width = if records.is_empty() {
        0
    } else if inline.len() > u16::MAX as usize {
        4
    } else {
        2
    };
    let parameter = hybrid_mode_parameter(column_count, width).unwrap();
    LittleEndian::write_u32(&mut body[HEADER_MODE_PARAMETER_OFFSET..], parameter);
    mark(&mut body, HEADER_MODE_SECTION_1_OFFSET);
    if width != 0 {
        assert_eq!(records.len(), rows);
        encode_bounded_ends_byte_planes(&mut body, &ends, width).unwrap();
    }
    body.extend_from_slice(directory);
    mark(&mut body, HEADER_MODE_SECTION_2_OFFSET);
    body.extend(inline);
    body.extend_from_slice(column_area);
    mark(&mut body, HEADER_KEY_SUFFIXES_OFFSET);
    body.extend(0..rows as u8);
    mark(&mut body, HEADER_OLD_VERSIONS_OFFSET);
    mark(&mut body, HEADER_USER_METAS_OFFSET);
    for row in 0..rows {
        body.extend([row as u8, 0xaa]);
    }
    mark(&mut body, HEADER_RAW_VALUES_OFFSET);
    mark(&mut body, HEADER_BLOB_REFS_OFFSET);
    mark(&mut body, HEADER_BODY_LEN_OFFSET);
    body
}

const ROWS: usize = 66;
const WORDS: [&[u8]; 3] = [b"aaa", b"b", b"cc"];

fn expected_row(row: usize, mixed: bool) -> Vec<u8> {
    let mut columns = vec![
        Column::new(2, ScalarValue::Bytes(Some(vec![row as u8, !(row as u8)]))),
        Column::new(4, ScalarValue::Bytes(None)),
        Column::new(6, ScalarValue::Bytes(row.is_multiple_of(2).then(Vec::new))),
    ];
    if row.is_multiple_of(2) {
        columns.push(Column::new(10, ScalarValue::Bytes(None)));
    } else {
        let word = WORDS[(row / 2) % WORDS.len()];
        columns.push(Column::new(8, ScalarValue::Bytes(Some(word.to_vec()))));
    }
    match row % 3 {
        0 => columns.push(Column::new(12, ScalarValue::Bytes(None))),
        1 => columns.push(Column::new(
            12,
            ScalarValue::Bytes(Some(vec![row as u8; 1 + row % 2])),
        )),
        _ => {}
    }
    if mixed {
        columns.push(Column::new(1, ScalarValue::Bytes(Some(vec![row as u8]))));
        columns.push(Column::new(5, ScalarValue::Bytes(None)));
        columns.push(Column::new(300, ScalarValue::Bytes(Some(Vec::new()))));
    }
    row_v2(columns)
}

fn column_block(mixed: bool) -> Vec<u8> {
    use RowV2CellState::{Absent, Null, Value};
    use RowV2ColumnStateEncoding::{Bitmaps, NullOrAbsent, ValueOrAbsent, ValueOrNull};

    let expected = (0..ROWS)
        .map(|row| expected_row(row, mixed))
        .collect::<Vec<_>>();
    let mut records = Vec::new();
    if mixed {
        for row in 0..ROWS {
            // IDs 1 (one byte), 5 (NULL), 300 (empty). The last ID forces BIG.
            records.push(vec![3, 2, 1, row as u8, 9, 0xce, 4, 0]);
        }
    }

    // Each ID delta is two. Pin the tags independently of the decoder. These
    // six columns exercise every state encoding in one shared directory.
    let mut directory = vec![
        2, 0x44, 2, // ID 2, all values, fixed width 2
        2, 0x01, // ID 4, all NULL
        2, 0x33, 33, 0, // ID 6, value/NULL, inline empty constant
        2, 0x94, 33, 24, // ID 8, value/missing, packed dictionary
        2, 0x81, // ID 10, NULL/missing
        2, 0x1a, 22, // ID 12, value/NULL/missing, Offset16
    ];
    let mut area = (0..ROWS as u8).collect::<Vec<_>>();
    area.extend((0..ROWS as u8).map(|n| !n));
    for (encoding, pattern) in [
        (ValueOrNull, &[Value, Null][..]),
        (ValueOrAbsent, &[Absent, Value]),
        (NullOrAbsent, &[Null, Absent]),
        (Bitmaps, &[Null, Value, Absent]),
    ] {
        let states = pattern
            .iter()
            .copied()
            .cycle()
            .take(ROWS)
            .collect::<Vec<_>>();
        let (bits, ranks, _) = encode_states(&states, encoding).unwrap();
        area.extend(bits);
        area.extend(ranks);
        if encoding == ValueOrAbsent {
            let dictionary = BTreeMap::from([
                (b"aaa".to_vec(), 0),
                (b"b".to_vec(), 1),
                (b"cc".to_vec(), 2),
            ]);
            let words = WORDS.iter().copied().cycle().take(33).collect::<Vec<_>>();
            area.extend(encode_dictionary_values(&words, 24, &dictionary).unwrap());
        }
    }
    let values = (1..ROWS)
        .step_by(3)
        .map(|row| vec![row as u8; 1 + row % 2])
        .collect::<Vec<_>>();
    let refs = values.iter().map(Vec::as_slice).collect::<Vec<_>>();
    let mut payload = Vec::new();
    encode_cumulative_value_ends_byte_planes(&mut payload, &refs, 2).unwrap();
    payload.extend(values.into_iter().flatten());
    put_var_u32(&mut directory, payload.len() as u32);
    area.extend(payload);
    hybrid_block(&expected, &records, 6, &directory, &area)
}

#[test]
fn inner_key_prefix_resembling_a_keyspace_survives_reconstruction_and_seek() {
    let view = SplitColumnsBlockView::open(column_block(false).into()).unwrap();
    let prefix = view.common_prefix();
    // This block uses each row index as its one-byte key suffix.
    for (suffix, key) in [(b'0', b"xabc0"), (b'1', b"xabc1")] {
        let row = usize::from(suffix);
        let entry = view.row_entry(row).unwrap();
        let stored_suffix = view.key_suffix_for_entry(entry).unwrap();
        assert_eq!([prefix, stored_suffix].concat(), key.as_slice());

        let found = view.lower_bound_row(&key[prefix.len()..]).unwrap().unwrap();
        assert_eq!(found.row, row);
    }
}

#[test]
fn column_ranks_and_inline_fields_survive_forward_reads_skips_and_backtracking() {
    let mut buffer = RowV2MaterializationBuffer::default();
    for mixed in [false, true] {
        let view = SplitColumnsBlockView::open(column_block(mixed).into()).unwrap();
        assert_eq!(view.column_directory_memory_usage(), 6 * (16 + 4));
        buffer.invalidate_column_cache();
        for row in [0, 1, 2, 62, 63, 64, 65, 64, 63, 65, 0] {
            let entry = view.lower_bound_row(&[row as u8]).unwrap().unwrap();
            assert_eq!(entry.row, row);
            view.materialize_row_for_entry(entry, &mut buffer).unwrap();
            assert_eq!(buffer.value(), expected_row(row, mixed));
        }
    }
}

#[test]
fn point_get_reuses_prepared_fields_without_materializing_an_intermediate_row() {
    let view = SplitColumnsBlockView::open(column_block(true).into()).unwrap();
    let mut output = vec![0xff; 512];
    for row in [0, 2, 63, 64, 65] {
        let mut buffer = RowV2MaterializationBuffer::default();
        let entry = view.row_entry(row).unwrap();
        let expected = expected_row(row, true);
        let summary = view.row_summary(entry).unwrap();
        assert_eq!(summary.logical_len, expected.len());
        assert_eq!(summary.present_count, if row % 3 == 2 { 7 } else { 8 });
        assert_eq!(buffer.work_counts(), (0, 0));

        let user_meta = view.user_meta_for_entry(entry).unwrap();
        view.encode_value_for_point_get(entry, user_meta, &mut output, &mut buffer)
            .unwrap();
        assert_eq!(
            output,
            Value::encode_buf(0, &[row as u8, 0xaa], VERSION_BASE + row as u64, &expected)
        );
        assert!(buffer.value().is_empty());
        assert_eq!(buffer.work_counts(), (1, 1));

        view.materialize_row_for_entry(entry, &mut buffer).unwrap();
        view.materialize_row_for_entry(entry, &mut buffer).unwrap();
        assert_eq!(buffer.value(), expected);
        assert_eq!(buffer.work_counts(), (1, 2));
    }
}

#[test]
fn inline_only_rows_preserve_empty_rows_and_big_value_offsets() {
    let large = vec![0x5a; u16::MAX as usize + 1];
    let expected = [
        row_v2(Vec::new()),
        row_v2(vec![Column::new(
            1,
            ScalarValue::Bytes(Some(large.clone())),
        )]),
        row_v2(vec![
            Column::new(1, ScalarValue::Bytes(Some(vec![0xaa]))),
            Column::new(2, ScalarValue::Bytes(None)),
            Column::new(3, ScalarValue::Bytes(Some(Vec::new()))),
        ]),
    ];
    let mut large_record = Vec::new();
    append_sparse_record(
        &mut large_record,
        &large,
        &[CellSpan {
            id: 1,
            state: RowV2CellState::Value,
            value_start: 0,
            value_len: large.len() as u32,
        }],
    )
    .unwrap();
    // The last row contains a value, a NULL and an empty value in ID order.
    let records = [vec![0], large_record, vec![3, 2, 1, 0xaa, 3, 2, 0]];
    let block = hybrid_block(&expected, &records, 0, &[], &[]);
    let view = SplitColumnsBlockView::open(block.into()).unwrap();
    let mut buffer = RowV2MaterializationBuffer::default();
    for row in [0, 1, 2, 0] {
        let entry = view.row_entry(row).unwrap();
        view.materialize_row_for_entry(entry, &mut buffer).unwrap();
        assert_eq!(buffer.value(), expected[row]);
    }
}

#[test]
fn open_rejects_invalid_section_and_directory_extents() {
    let body = column_block(false);
    let directory = section_start(&body, HEADER_MODE_SECTION_1_OFFSET);
    let first_checkpoint = directory - ROWS.div_ceil(RANK_CHECKPOINT_STRIDE) * ROW_RANK_ENTRY_LEN;
    for (index, replacement) in [
        (HEADER_MAGIC_OFFSET, 0),
        (HEADER_KEY_END_WIDTH_OFFSET, 1),
        (first_checkpoint, 1), // no values precede row zero
        (directory + 2, 0),    // zero fixed width
        (directory + 3, 0),    // duplicate ID
        (directory + 6, 0xb2), // unknown state tag
        (directory + 11, 67),  // more values than rows
        (directory + 12, 25),  // dictionary extent reaches into the next column
    ] {
        let mut corrupted = body.clone();
        corrupted[index] = replacement;
        assert!(
            SplitColumnsBlockView::open(corrupted.into()).is_err(),
            "index {}",
            index
        );
    }
    let mut corrupted = body;
    LittleEndian::write_u32(
        &mut corrupted[HEADER_MODE_SECTION_2_OFFSET..],
        directory as u32 - 1,
    );
    SplitColumnsBlockView::open(corrupted.into()).unwrap_err();
}

#[test]
fn fixed_user_metadata_requires_whole_rows_and_a_byte_sized_width() {
    let open = |len| {
        let mut body = column_block(false);
        let start = section_start(&body, HEADER_USER_METAS_OFFSET);
        body.resize(start + len, 0xab);
        mark(&mut body, HEADER_RAW_VALUES_OFFSET);
        mark(&mut body, HEADER_BLOB_REFS_OFFSET);
        mark(&mut body, HEADER_BODY_LEN_OFFSET);
        SplitColumnsBlockView::open(body.into())
    };
    let max_width = usize::from(u8::MAX);
    let view = open(ROWS * max_width).unwrap();
    let last = view.row_entry(ROWS - 1).unwrap();
    assert_eq!(
        view.user_meta_for_entry(last).unwrap(),
        [0xab; u8::MAX as usize]
    );

    open(ROWS * max_width - 1).unwrap_err();
    open(ROWS * (max_width + 1)).unwrap_err();
}

#[test]
fn malformed_fields_are_checked_on_access_without_blocking_metadata_reads() {
    let body = column_block(false);
    let area = section_start(&body, HEADER_MODE_SECTION_2_OFFSET);
    // Columns 6 and 8 each have nine bitmap bytes and a two-byte rank.
    // Column 10 only has the bitmap. Column 12 has two bitmaps and a rank.
    let dictionary = area + 2 * ROWS + 2 * (9 + 2);
    let bitmaps = dictionary + 24 + 9;
    let ranks = bitmaps + 2 * 9;
    let offsets = ranks + 2;
    for (index, replacement, row) in [
        (dictionary + 3, 0xff, 1),       // packed dictionary ID 3 is out of range
        (bitmaps, body[bitmaps] | 1, 0), // NULL and value bits overlap
        (ranks, 255, 64),                // value ordinal exceeds the column count
        (offsets, 255, 1),               // end exceeds the payload
    ] {
        let mut corrupted = body.clone();
        corrupted[index] = replacement;
        let view = SplitColumnsBlockView::open(corrupted.into()).unwrap();
        let entry = view.row_entry(row).unwrap();
        let summary = view.row_summary(entry).unwrap();
        assert_eq!(summary.logical_len, expected_row(row, false).len());
        let mut buffer = RowV2MaterializationBuffer::default();
        view.materialize_row_for_entry(entry, &mut buffer)
            .unwrap_err();
        assert!(buffer.value().is_empty());
        let other = view.row_entry(2).unwrap();
        view.materialize_row_for_entry(other, &mut buffer).unwrap();
        assert_eq!(buffer.value(), expected_row(2, false));
    }
}

#[test]
fn failed_mixed_row_discards_output_and_forward_cursors() {
    let body = column_block(true);
    let lengths = section_start(&body, HEADER_ROW_AREA_OFFSET) + 2 * ROWS;
    let counts = lengths + 4 * ROWS;
    let second_record = section_start(&body, HEADER_MODE_SECTION_2_OFFSET) + 8;
    for (index, replacement) in [
        (lengths + 1, body[lengths + 1] ^ 1),
        (counts + 1, body[counts + 1] ^ 1),
        (second_record, 0),          // trailing inline bytes
        (second_record + 1, 2 << 1), // inline ID duplicates column 2
    ] {
        let mut corrupted = body.clone();
        corrupted[index] = replacement;
        let view = SplitColumnsBlockView::open(corrupted.into()).unwrap();
        let mut buffer = RowV2MaterializationBuffer::default();
        view.materialize_row_for_entry(view.row_entry(0).unwrap(), &mut buffer)
            .unwrap();
        assert_eq!(buffer.value(), expected_row(0, true));

        let entry = view.row_entry(1).unwrap();
        view.row_summary(entry).unwrap();
        view.materialize_row_for_entry(entry, &mut buffer)
            .unwrap_err();
        assert!(buffer.value().is_empty());
        assert!(!buffer.is_materialized());

        view.materialize_row_for_entry(view.row_entry(2).unwrap(), &mut buffer)
            .unwrap();
        assert_eq!(buffer.value(), expected_row(2, true));
        assert_eq!(buffer.work_counts(), (2, 2));
    }
}

#[test]
fn hybrid_raw_row_keeps_checksum_bytes_and_occupies_no_column_value() {
    let mut raw = row_v2(vec![Column::new(1, ScalarValue::Bytes(Some(vec![7])))]);
    raw[1] |= 0x02;
    raw.extend([1, 0xde, 0xad, 0xbe, 0xef]);

    let mut body = header(
        BlockMode::Hybrid,
        HAS_COLUMNS_FLAG | HAS_ROW_SUMMARIES_FLAG,
        3,
    );
    body[HEADER_VERSION_WIDTH_OFFSET] = 1;
    body[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET] = 1;
    body[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET] = 1;
    LittleEndian::write_u32(
        &mut body[HEADER_MODE_PARAMETER_OFFSET..],
        hybrid_mode_parameter(1, 0).unwrap(),
    );
    body.extend([0, 1, 2]); // version deltas
    body.extend([
        RecordKind::RowV2Columns as u8,
        RecordKind::RawValue as u8,
        RecordKind::RowV2Columns as u8,
    ]);
    let raw_length_offset = body.len() + 1;
    body.extend([10, 0, 10]); // logical lengths
    let raw_count_offset = body.len() + 1;
    body.extend([1, 0, 1]); // present field counts
    body.extend((raw.len() as u16).to_le_bytes());
    append_row_rank_checkpoint(&mut body, [0; 3]);
    mark(&mut body, HEADER_MODE_SECTION_1_OFFSET);
    body.extend([1, 0xc4, 2, 1]); // ID 1, value/missing, two values of width one
    mark(&mut body, HEADER_MODE_SECTION_2_OFFSET);
    body.extend([0b101, 11, 22]);
    mark(&mut body, HEADER_KEY_SUFFIXES_OFFSET);
    body.extend([0, 1, 2]);
    mark(&mut body, HEADER_OLD_VERSIONS_OFFSET);
    mark(&mut body, HEADER_USER_METAS_OFFSET);
    mark(&mut body, HEADER_RAW_VALUES_OFFSET);
    body.extend_from_slice(&raw);
    mark(&mut body, HEADER_BLOB_REFS_OFFSET);
    mark(&mut body, HEADER_BODY_LEN_OFFSET);

    for index in [raw_length_offset, raw_count_offset] {
        let mut corrupted = body.clone();
        corrupted[index] = 1;
        SplitColumnsBlockView::open(corrupted.into()).unwrap_err();
    }

    let view = SplitColumnsBlockView::open(body.into()).unwrap();
    let mut buffer = RowV2MaterializationBuffer::default();
    view.materialize_row_for_entry(view.row_entry(0).unwrap(), &mut buffer)
        .unwrap();
    assert_eq!(
        buffer.value(),
        row_v2(vec![Column::new(1, ScalarValue::Bytes(Some(vec![11])))])
    );
    let entry = view.row_entry(1).unwrap();
    assert_eq!(view.raw_value(entry).unwrap(), raw);
    view.row_summary(entry).unwrap_err();
    view.materialize_row_for_entry(view.row_entry(2).unwrap(), &mut buffer)
        .unwrap();
    assert_eq!(
        buffer.value(),
        row_v2(vec![Column::new(1, ScalarValue::Bytes(Some(vec![22])))])
    );
}
