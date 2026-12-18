// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.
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

use super::*;
use crate::table::sstable::split_columns_block_codec::{VARINT_FIXTURES, fixed_key_suffix_len};

#[test]
fn single_bitmap_tags_distinguish_null_and_missing_and_omit_unused_ranks() {
    use CellState::{Absent, Null, Value};
    use StateEncoding::{NullOrAbsent, ValueOrAbsent, ValueOrNull};

    // The set bits straddle the first nonzero checkpoint. Check literal tags
    // separately from the state selector and include inline payload flags.
    let mut columns = Vec::new();
    for (id, encoding, one, zero) in [
        (1, ValueOrNull, Value, Null),
        (2, ValueOrAbsent, Value, Absent),
        (3, NullOrAbsent, Null, Absent),
    ] {
        let mut states = [zero; 65];
        states[63] = one;
        states[64] = one;
        let has_values = one == Value;
        let layout = ColumnEncodingLayout {
            state_encoding: encoding,
            value_encoding: if has_values {
                ValueEncoding::Constant
            } else {
                ValueEncoding::NoValues
            },
            value_count: if has_values { 2 } else { 0 },
            aux: 0,
            state_len: 9,
            ranks_len: if has_values { 2 } else { 0 },
            values_len: 0,
            inline_value_len: has_values.then_some(0),
        };
        let values: &[&[u8]] = if has_values { &[b"", b""] } else { &[] };
        columns.push(encode_column(None, id, &states, values, layout).unwrap());
    }
    let mut directory = Vec::new();
    let mut area = Vec::new();
    encode_column_run(&columns, &mut directory, &mut area).unwrap();
    assert_eq!(directory, [1, 0x33, 2, 0, 1, 0xb0, 2, 0, 1, 0x81]);
    let bitmap = [0, 0, 0, 0, 0, 0, 0, 0x80, 1];
    assert_eq!(
        area,
        [&bitmap[..], &[1, 0], &bitmap, &[1, 0], &bitmap].concat()
    );
    assert_eq!(
        bitmap_state_sizes(65, 3, 2).unwrap().column_area,
        area.len()
    );
    encode_states(&[Value, Null], ValueOrAbsent).unwrap_err();
    encode_states(&[Null, Absent], ValueOrNull).unwrap_err();
}

#[test]
fn integer_widths_and_varints_match_wire_fixtures() {
    for (value, width) in [
        (255, 1),
        (256, 2),
        (65535, 2),
        (65536, 4),
        (u64::from(u32::MAX), 4),
        (u64::from(u32::MAX) + 1, 8),
    ] {
        assert_eq!(packed_width(value, &[1, 2, 4, 8]), width);
    }
    let mut packed = Vec::new();
    put_packed(&mut packed, 0x0807_0605_0403_0201, 8);
    assert_eq!(packed, [1, 2, 3, 4, 5, 6, 7, 8]);
    for &(value, expected) in VARINT_FIXTURES {
        let mut encoded = Vec::new();
        put_var_u64(&mut encoded, value);
        assert_eq!(encoded, expected);
        assert_eq!(var_u64_len(value), expected.len());
        if let Ok(value) = u32::try_from(value) {
            encoded.clear();
            put_var_u32(&mut encoded, value);
            assert_eq!(encoded, expected);
            assert_eq!(var_u32_len(value), expected.len());
        }
    }
}

#[test]
fn byte_planes_keep_cumulative_column_ends_distinct_from_checkpoints() {
    let mut cumulative = Vec::new();
    encode_cumulative_value_ends_byte_planes(&mut cumulative, &[b"", b"a", b"bc"], 2).unwrap();
    assert_eq!(cumulative, [0, 1, 3, 0, 0, 0]);

    let values = vec![b"xy".as_slice(); 65];
    let ends: Vec<_> = (2..=130).step_by(2).collect();
    let mut bounded = Vec::new();
    encode_bounded_ends_byte_planes(&mut bounded, &ends, 2).unwrap();
    let mut expected = vec![2; 65];
    expected[63] = 128;
    expected.extend_from_slice(&[0; 65]);
    assert_eq!(bounded, expected);
    let mut lengths = Vec::new();
    encode_value_ends_byte_planes(&mut lengths, &values, 2).unwrap();
    assert_eq!(lengths, expected);
    cumulative.clear();
    encode_cumulative_value_ends_byte_planes(&mut cumulative, &values, 2).unwrap();
    assert_eq!(&cumulative[62..65], &[126, 128, 130]);
    encode_bounded_ends_byte_planes(&mut Vec::new(), &[2, 1], 2).unwrap_err();

    let large = vec![b'x'; 65535];
    let values = [large.as_slice(), b"x"];
    encode_cumulative_value_ends_byte_planes(&mut Vec::new(), &values, 2).unwrap_err();
    cumulative.clear();
    encode_cumulative_value_ends_byte_planes(&mut cumulative, &values, 4).unwrap();
    assert_eq!(cumulative, [0xff, 0, 0xff, 0, 0, 1, 0, 0]);
}

#[test]
fn fixed_key_suffixes_omit_ends_and_variable_suffixes_keep_checkpoints() {
    for ends in [&[0][..], &[0, 0, 0], &[3, 6, 9], &[32768, 65536, 98304]] {
        let mut output = vec![0xaa];
        encode_key_ends_byte_planes(&mut output, ends, KEY_SUFFIX_FIXED).unwrap();
        assert_eq!(output, [0xaa]);
        let suffix_len = fixed_key_suffix_len(*ends.last().unwrap() as usize, ends.len()).unwrap();
        assert_eq!(suffix_len, ends[0] as usize);
        for (row, end) in ends.iter().enumerate() {
            assert_eq!((row + 1) * suffix_len, *end as usize);
        }
    }
    for ends in [&[][..], &[2, 5], &[1, 0], &[u32::MAX, 0]] {
        encode_key_ends_byte_planes(&mut Vec::new(), ends, KEY_SUFFIX_FIXED).unwrap_err();
    }
    fixed_key_suffix_len(0, 0).unwrap_err();
    fixed_key_suffix_len(7, 3).unwrap_err();

    let mut output = Vec::new();
    encode_key_ends_byte_planes(&mut output, &[1, 3, 6], 2).unwrap();
    assert_eq!(output, [1, 2, 3, 0, 0, 0]);
    encode_key_ends_byte_planes(&mut Vec::new(), &[1], 1).unwrap_err();
}

#[test]
fn base_values_preserve_fixed_planes_and_empty_variable_values() {
    let fixed = ColumnValueLayout {
        encoding: ValueEncoding::FixedWidth,
        aux: 2,
        values_len: 6,
    };
    assert_eq!(fixed.serialized_cost(), Some(7));
    let (_, _, encoded) = encode_base_values(&[b"ab", b"cd", b"ef"], fixed).unwrap();
    assert_eq!(encoded, b"acebdf");
    encode_base_values(&[b"ab", b"c", b"ef"], fixed).unwrap_err();
    encode_base_values(&[b"ab"], ColumnValueLayout { aux: 0, ..fixed }).unwrap_err();
    let variable = ColumnValueLayout {
        encoding: ValueEncoding::Offset16,
        aux: 0,
        values_len: 9,
    };
    assert_eq!(variable.serialized_cost(), Some(10));
    let (_, _, encoded) = encode_base_values(&[b"", b"a", b"bc"], variable).unwrap();
    assert_eq!(encoded, [0, 1, 3, 0, 0, 0, b'a', b'b', b'c']);
    encode_base_values(
        &[b"", b"a", b"bc"],
        ColumnValueLayout {
            values_len: 8,
            ..variable
        },
    )
    .unwrap_err();
}

#[test]
fn inline_records_preserve_missing_null_empty_and_lengths() {
    let row = b"1234567abcdefgh";
    // ID 1 is NULL, ID 2 is missing, and ID 3 is a present empty value.
    let cells = [
        CellSpan {
            id: 1,
            state: CellState::Null,
            value_start: 0,
            value_len: 0,
        },
        CellSpan {
            id: 3,
            state: CellState::Value,
            value_start: 0,
            value_len: 0,
        },
        CellSpan {
            id: 4,
            state: CellState::Value,
            value_start: 0,
            value_len: 7,
        },
        CellSpan {
            id: 132,
            state: CellState::Value,
            value_start: 7,
            value_len: 8,
        },
    ];
    let sparse = [
        4, 3, 4, 0, 2, 7, b'1', b'2', b'3', b'4', b'5', b'6', b'7', 0x80, 2, 8, b'a', b'b', b'c',
        b'd', b'e', b'f', b'g', b'h',
    ];
    let mut encoded = Vec::new();
    append_sparse_record(&mut encoded, row, &cells).unwrap();
    assert_eq!(encoded, sparse);
    assert_eq!(sparse_record_len(&cells).unwrap(), sparse.len());
    encoded.clear();
    append_sparse_record(&mut encoded, b"", &[]).unwrap();
    assert_eq!(encoded, [0]);
    assert_eq!(sparse_record_len(&[]).unwrap(), 1);

    let invalid_ids = [cells[1], cells[0]];
    append_sparse_record(&mut Vec::new(), row, &invalid_ids).unwrap_err();
    sparse_record_len(&invalid_ids).unwrap_err();
    CellSpan {
        value_start: u32::MAX,
        ..cells[2]
    }
    .value(row)
    .unwrap_err();
}

#[test]
fn column_directory_and_sizes_match_literal_wire_bytes() {
    let variable = ColumnEncodingLayout {
        state_encoding: StateEncoding::Bitmaps,
        value_encoding: ValueEncoding::Offset16,
        value_count: 2,
        aux: 0,
        state_len: 2,
        ranks_len: 0,
        values_len: 6,
        inline_value_len: None,
    };
    let constant = ColumnEncodingLayout {
        state_encoding: StateEncoding::AllValue,
        value_encoding: ValueEncoding::Constant,
        value_count: 4,
        aux: 0,
        state_len: 0,
        ranks_len: 0,
        values_len: 0,
        inline_value_len: Some(0),
    };
    let columns = [
        encode_column(
            None,
            3,
            &[
                CellState::Absent,
                CellState::Null,
                CellState::Value,
                CellState::Value,
            ],
            &[b"", b"ab"],
            variable,
        )
        .unwrap(),
        encode_column(
            None,
            130,
            &[CellState::Value; 4],
            &[b"".as_slice(); 4],
            constant,
        )
        .unwrap(),
    ];
    let mut directory = Vec::new();
    let mut area = Vec::new();
    encode_column_run(&columns, &mut directory, &mut area).unwrap();
    assert_eq!(directory, [3, 0x1a, 2, 6, 127, 0x30, 0]);
    assert_eq!(area, [0x0c, 2, 0, 2, 0, 0, b'a', b'b']);

    // Each ID delta occupies one byte, outside the per-column payload sizes.
    let mut sizes = ColumnSerializedSizes {
        directory: 2,
        column_area: 0,
    };
    sizes.add(column_layout_sizes(variable).unwrap()).unwrap();
    sizes.add(bitmap_state_sizes(4, 2, 1).unwrap()).unwrap();
    sizes.add(column_layout_sizes(constant).unwrap()).unwrap();
    assert_eq!((sizes.directory, sizes.column_area), (7, 8));
    assert_eq!(
        (sizes.directory, sizes.column_area),
        (directory.len(), area.len())
    );
    sizes
        .replace(
            column_layout_sizes(variable).unwrap(),
            column_layout_sizes(constant).unwrap(),
        )
        .unwrap();
    assert_eq!((sizes.directory, sizes.column_area), (6, 2));
    assert!(bitmap_state_sizes(65, usize::MAX, 1).is_err());
    let [first, _] = columns;
    encode_column_run(
        &[
            first,
            encode_column(
                None,
                3,
                &[CellState::Value; 4],
                &[b"".as_slice(); 4],
                constant,
            )
            .unwrap(),
        ],
        &mut Vec::new(),
        &mut Vec::new(),
    )
    .unwrap_err();
}

#[test]
fn column_directory_omits_uniform_counts_and_fixed_payload_lengths() {
    let fixed = ColumnEncodingLayout {
        state_encoding: StateEncoding::AllValue,
        value_encoding: ValueEncoding::FixedWidth,
        value_count: 3,
        aux: 2,
        state_len: 0,
        ranks_len: 0,
        values_len: 6,
        inline_value_len: None,
    };
    let null = ColumnEncodingLayout {
        state_encoding: StateEncoding::AllNull,
        value_encoding: ValueEncoding::NoValues,
        value_count: 0,
        aux: 0,
        values_len: 0,
        ..fixed
    };
    let mixed = ColumnEncodingLayout {
        state_encoding: StateEncoding::Bitmaps,
        value_count: 1,
        aux: 1,
        state_len: 2,
        values_len: 1,
        ..fixed
    };
    let columns = [
        encode_column(
            None,
            1,
            &[CellState::Value; 3],
            &[b"ab", b"cd", b"ef"],
            fixed,
        )
        .unwrap(),
        encode_column(None, 2, &[CellState::Null; 3], &[], null).unwrap(),
        encode_column(
            None,
            130,
            &[CellState::Value, CellState::Null, CellState::Absent],
            &[b"x"],
            mixed,
        )
        .unwrap(),
    ];
    let mut directory = Vec::new();
    let mut area = Vec::new();
    encode_column_run(&columns, &mut directory, &mut area).unwrap();
    assert_eq!(directory, [1, 0x44, 2, 1, 1, 0x80, 1, 0x46, 1, 1]);
    assert_eq!(area, [b'a', b'c', b'e', b'b', b'd', b'f', 1, 2, b'x']);
    let mut sizes = ColumnSerializedSizes {
        directory: 4, // The three ID deltas occupy 1, 1 and 2 bytes.
        column_area: 0,
    };
    for layout in [fixed, null, mixed] {
        sizes.add(column_layout_sizes(layout).unwrap()).unwrap();
    }
    sizes.add(bitmap_state_sizes(3, 2, 1).unwrap()).unwrap();
    assert_eq!(
        (sizes.directory, sizes.column_area),
        (directory.len(), area.len())
    );
}

#[test]
fn row_rank_checkpoints_count_payload_arenas_and_old_links_independently() {
    let mut ranks = RowRanks::default();
    let mut encoded = Vec::new();
    ranks.encode(&mut encoded).unwrap();
    assert_eq!(encoded, [0; 12]);
    ranks.add(RecordKind::RawValue, true).unwrap();
    ranks.add(RecordKind::BlobRef, false).unwrap();
    ranks.add(RecordKind::RowV2Columns, true).unwrap();
    ranks.add(RecordKind::Tombstone, true).unwrap();
    encoded.clear();
    ranks.encode(&mut encoded).unwrap();
    assert_eq!(encoded, [1, 0, 0, 0, 1, 0, 0, 0, 3, 0, 0, 0]);
}
