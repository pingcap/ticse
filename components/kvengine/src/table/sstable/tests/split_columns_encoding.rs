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

#[test]
fn test_encode_states_derives_consistent_bitmaps_ranks_and_count() {
    for row_count in [3usize, 7, 8, 9, 63, 64, 65, 127, 128, 129, 1000, 65535] {
        let states = (0..row_count)
            .map(|row| match row % 4 {
                0 => CellState::Value,
                1 => CellState::Null,
                _ => CellState::Absent,
            })
            .collect::<Vec<_>>();
        let (state, ranks, value_count) = encode_states(&states, StateEncoding::Bitmaps).unwrap();

        let bitmap_bytes = row_count.div_ceil(8);
        let (value_bits, null_bits) = state.split_at(bitmap_bytes);
        for (row, expected) in states.iter().enumerate() {
            let bit = 1 << (row % 8);
            assert_eq!(
                value_bits[row / 8] & bit != 0,
                *expected == CellState::Value
            );
            assert_eq!(null_bits[row / 8] & bit != 0, *expected == CellState::Null);
        }

        let expected_value_count = states
            .iter()
            .filter(|state| **state == CellState::Value)
            .count();
        assert_eq!(value_count as usize, expected_value_count);
        assert_eq!(
            ranks.len(),
            row_count.div_ceil(RANK_CHECKPOINT_STRIDE).saturating_sub(1) * COLUMN_RANK_ENTRY_LEN
        );
        for checkpoint in 1..row_count.div_ceil(RANK_CHECKPOINT_STRIDE) {
            let stored =
                LittleEndian::read_u16(&ranks[(checkpoint - 1) * COLUMN_RANK_ENTRY_LEN..]) as usize;
            let checkpoint_row = checkpoint * RANK_CHECKPOINT_STRIDE;
            let expected = states[..checkpoint_row]
                .iter()
                .filter(|state| **state == CellState::Value)
                .count();
            assert_eq!(stored, expected);
        }
    }

    let all_values = vec![CellState::Value; 65];
    let (state, ranks, value_count) = encode_states(&all_values, StateEncoding::AllValue).unwrap();
    assert!(state.is_empty());
    assert!(ranks.is_empty());
    assert_eq!(value_count, 65);

    let all_nulls = vec![CellState::Null; 65];
    let (state, ranks, value_count) = encode_states(&all_nulls, StateEncoding::AllNull).unwrap();
    assert!(state.is_empty());
    assert!(ranks.is_empty());
    assert_eq!(value_count, 0);

    // The last checkpoint exceeds u8 and remains representable by u16.
    let mut states = vec![CellState::Value; u16::MAX as usize];
    let last = states.len() - 1;
    states[last] = CellState::Null;
    let (_, ranks, _) = encode_states(&states, StateEncoding::ValueOrNull).unwrap();
    assert_eq!(LittleEndian::read_u16(&ranks[ranks.len() - 2..]), 65472);

    // Moving the NULL before the last checkpoint reduces its rank by one.
    states.swap(0, last);
    let (_, ranks, count) = encode_states(&states, StateEncoding::ValueOrNull).unwrap();
    assert_eq!(ranks.len(), 2046);
    assert_eq!(LittleEndian::read_u16(&ranks[ranks.len() - 2..]), 65471);
    assert_eq!(count, 65534);
    states.push(CellState::Absent);
    encode_states(&states, StateEncoding::Bitmaps).unwrap_err();
    assert!(bitmap_state_sizes(states.len(), 2, 1).is_err());
    states.fill(CellState::Value);
    encode_states(&states, StateEncoding::AllValue).unwrap_err();
}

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
    for (tag, expected) in [
        (0x33, ValueOrNull),
        (0xb0, ValueOrAbsent),
        (0x81, NullOrAbsent),
    ] {
        assert_eq!(
            StateEncoding::from_wire(tag & COLUMN_STATE_MASK),
            Some(expected)
        );
    }
    assert!(StateEncoding::from_wire(0x82).is_none());
    assert!(StateEncoding::from_wire(0x83).is_none());
    encode_states(&[Value, Null], ValueOrAbsent).unwrap_err();
    encode_states(&[Null, Absent], ValueOrNull).unwrap_err();
}

#[test]
fn test_encode_column_rejects_projected_value_count_drift() {
    let states = [CellState::Value, CellState::Null, CellState::Absent];
    let value = [42u8];
    let values = [&value[..]];
    let inconsistent_layout = ColumnEncodingLayout {
        state_encoding: StateEncoding::Bitmaps,
        value_encoding: ValueEncoding::FixedWidth,
        value_count: 2,
        aux: 1,
        state_len: 2,
        ranks_len: 0,
        values_len: 2,
        inline_value_len: None,
    };

    encode_column(None, 1, &states, &values, inconsistent_layout).unwrap_err();
}

fn encode_test_dictionary(values: &[&[u8]], len: usize) -> Option<Vec<u8>> {
    let mut dictionary = BTreeMap::new();
    for &value in values {
        let slot = dictionary.len();
        dictionary.entry(value.to_vec()).or_insert(slot);
    }
    encode_dictionary_values(values, len, &dictionary)
}

#[test]
fn test_encode_dictionary_values_enforces_representable_count() {
    const MAX_DICTIONARY_COUNT: usize = u16::MAX as usize;

    let owned_values = (0..=u16::MAX)
        .map(|value| value.to_le_bytes())
        .collect::<Vec<_>>();
    let values = owned_values
        .iter()
        .map(|value| value.as_slice())
        .collect::<Vec<_>>();

    let max_encoded_len = DICTIONARY_HEADER_LEN + MAX_DICTIONARY_COUNT * 4;
    let encoded = encode_test_dictionary(&values[..MAX_DICTIONARY_COUNT], max_encoded_len)
        .expect("u16::MAX dictionary entries must remain encodable");
    assert_eq!(encoded.len(), max_encoded_len);
    assert_eq!(LittleEndian::read_u16(&encoded), u16::MAX);

    let overflow_encoded_len = DICTIONARY_HEADER_LEN + values.len() * 4;
    assert!(encode_test_dictionary(&values, overflow_encoded_len).is_none());
}

#[test]
fn dictionary_reuses_non_sorted_slots_and_rejects_inconsistent_statistics() {
    let values: &[&[u8]] = &[b"b", b"a", b"b"];
    let mut slots = BTreeMap::from([(b"b".to_vec(), 0), (b"a".to_vec(), 1)]);
    let layout = ColumnEncodingLayout {
        state_encoding: StateEncoding::AllValue,
        value_encoding: ValueEncoding::Dictionary,
        value_count: 3,
        aux: 0,
        state_len: 0,
        ranks_len: 0,
        values_len: 6,
        inline_value_len: None,
    };
    let encode = |dict| encode_column(dict, 1, &[CellState::Value; 3], values, layout);
    let column = encode(Some(&slots)).unwrap();
    assert_eq!(column.values, [2, 0, 0x80, 0b101, b'a', b'b']);
    encode(None).unwrap_err();
    // A decoder cannot address more dictionary entries than stored values.
    assert!(encode_dictionary_values(&[b"a"], 6, &slots).is_none());
    slots.insert(b"a".to_vec(), 0);
    assert!(encode_dictionary_values(values, 6, &slots).is_none());
}

#[test]
fn test_dictionary_ids_pack_bit_boundaries_without_equal_width_offsets() {
    for (count, bits) in [
        (2usize, 1usize),
        (3, 2),
        (4, 2),
        (7, 3),
        (8, 3),
        (16, 4),
        (255, 8),
        (256, 8),
        (257, 9),
        (32768, 15),
        (32769, 16),
        (65535, 16),
    ] {
        let owned = (0..count)
            .map(|index| (index as u16).to_be_bytes())
            .collect::<Vec<_>>();
        let values = owned
            .iter()
            .rev()
            .map(|value| value.as_slice())
            .collect::<Vec<_>>();
        let ids_len = (count * bits).div_ceil(8);
        let expected_len = 3 + ids_len + count * 2;
        let encoded = encode_test_dictionary(&values, expected_len).unwrap();
        assert_eq!(encoded.len(), expected_len);
        assert_eq!(&encoded[..3], &[count as u8, (count >> 8) as u8, 0x80]);
        assert_eq!(&encoded[3 + ids_len..], owned.as_flattened());
        for rank in 0..count {
            // Read each bit independently to check packing across byte boundaries.
            let mut id = 0usize;
            for bit in 0..bits {
                let position = rank * bits + bit;
                id |= usize::from((encoded[3 + position / 8] >> (position % 8)) & 1) << bit;
            }
            assert_eq!(id, count - rank - 1, "dictionary {count}, rank {rank}");
        }
        if count * bits % 8 != 0 {
            assert_eq!(encoded[3 + ids_len - 1] >> (count * bits % 8), 0);
        }
        assert!(encode_test_dictionary(&values, expected_len + 1).is_none());
    }
}

#[test]
fn test_dictionary_variable_offsets_follow_ids_and_preserve_empty_values() {
    let values: &[&[u8]] = &[b"cde", b"", b"ab", b"cde", b"ab"];
    let encoded = encode_test_dictionary(values, 16).unwrap();
    assert_eq!(
        encoded,
        [
            3, 0, 0x82, 0x92, 0x01, 0, 0, 2, 0, 5, 0, b'a', b'b', b'c', b'd', b'e'
        ]
    );

    let long = vec![b'z'; u16::MAX as usize + 1];
    let values = [long.as_slice(), b"", b"a", long.as_slice()];
    let expected_len = 3 + 1 + 3 * 4 + long.len() + 1;
    let encoded = encode_test_dictionary(&values, expected_len).unwrap();
    assert_eq!(&encoded[..4], &[3, 0, 0x84, 0x92]);
    assert_eq!(LittleEndian::read_u32(&encoded[4..]), 0);
    assert_eq!(LittleEndian::read_u32(&encoded[8..]), 1);
    assert_eq!(LittleEndian::read_u32(&encoded[12..]), 65537);

    // One distinct empty value needs neither ID bits nor value bytes.
    let encoded = encode_test_dictionary(&[b"", b""], 3).unwrap();
    assert_eq!(encoded, [1, 0, 0x80]);
    assert_eq!(
        decode_dictionary_value_range(&encoded, 2, 1).unwrap(),
        (3, 3)
    );
}

#[test]
fn packed_dictionary_reads_all_id_widths_and_unaligned_final_ids() {
    for (count, bits) in [
        (2usize, 1usize),
        (3, 2),
        (4, 2),
        (7, 3),
        (8, 3),
        (16, 4),
        (255, 8),
        (256, 8),
        (257, 9),
        (32768, 15),
        (32769, 16),
        (65535, 16),
    ] {
        let ids_len = (count * bits).div_ceil(8);
        let mut bytes = vec![0; 3 + ids_len];
        LittleEndian::write_u16(&mut bytes, count as u16);
        bytes[2] = 0x80;
        for rank in 0..count {
            let id = count - rank - 1;
            // Build an independent bit-by-bit fixture, not the writer's byte accumulator.
            for bit in 0..bits {
                let position = rank * bits + bit;
                bytes[3 + position / 8] |= (((id >> bit) & 1) as u8) << (position % 8);
            }
        }
        for id in 0..count {
            bytes.extend_from_slice(&(id as u16).to_le_bytes());
        }
        let header = DictionaryHeader::parse(&bytes, count).unwrap();
        for rank in 0..count {
            let (start, end) = header.value_range(&bytes, rank).unwrap();
            assert_eq!(
                LittleEndian::read_u16(&bytes[start..end]) as usize,
                count - rank - 1
            );
        }
        header.value_range(&bytes, count).unwrap_err();
        header.value_range(&bytes, usize::MAX).unwrap_err();
    }
}

#[test]
fn packed_dictionary_rejects_invalid_headers_and_preserves_per_id_errors() {
    let valid = [3, 0, 0x80, 0x24, b'a', b'b', b'c'];
    for truncated in 0..4 {
        DictionaryHeader::parse(&valid[..truncated], 3).unwrap_err();
    }
    for layout in [0, 2, 4, 0x81, 0x83, 0x85, 0xff] {
        let mut bytes = valid;
        bytes[2] = layout;
        DictionaryHeader::parse(&bytes, 3).unwrap_err();
    }
    DictionaryHeader::parse(&[0, 0, 0x80], 3).unwrap_err();
    DictionaryHeader::parse(&valid, 2).unwrap_err();
    DictionaryHeader::parse(&valid, usize::MAX).unwrap_err();
    DictionaryHeader::parse(&valid[..6], 3).unwrap_err();
    let mut bytes = valid;
    bytes[3] |= 3;
    let header = DictionaryHeader::parse(&bytes, 3).unwrap();
    header.value_range(&bytes, 0).unwrap_err();
    let (start, end) = header.value_range(&bytes, 1).unwrap();
    assert_eq!(&bytes[start..end], b"b");
    header.value_range(&bytes[..6], 1).unwrap_err();

    // The final byte's unused high bits do not belong to any selected ID.
    bytes = valid;
    bytes[3] |= 0xc0;
    let header = DictionaryHeader::parse(&bytes, 3).unwrap();
    assert_eq!(header.value_range(&bytes, 2).unwrap(), (6, 7));
}

#[test]
fn packed_dictionary_checks_only_selected_variable_value_offsets() {
    // IDs [0, 1, 2], then cumulative ends [0, 1, 3], then values ["", "a", "bc"].
    let valid = [3, 0, 0x82, 0x24, 0, 0, 1, 0, 3, 0, b'a', b'b', b'c'];
    let header = DictionaryHeader::parse(&valid, 3).unwrap();
    for (rank, expected) in [b"".as_slice(), b"a", b"bc"].iter().enumerate() {
        let (start, end) = header.value_range(&valid, rank).unwrap();
        assert_eq!(&valid[start..end], *expected);
    }
    for truncated in 4..valid.len() {
        DictionaryHeader::parse(&valid[..truncated], 3).unwrap_err();
    }
    let mut bytes = valid;
    LittleEndian::write_u16(&mut bytes[6..], 4);
    let header = DictionaryHeader::parse(&bytes, 3).unwrap();
    let (start, end) = header.value_range(&bytes, 0).unwrap();
    assert_eq!(&bytes[start..end], b"");
    header.value_range(&bytes, 1).unwrap_err();
    header.value_range(&bytes, 2).unwrap_err();

    let mut wide = vec![3, 0, 0x84, 0x24];
    for end in [0u32, 1, 65537] {
        wide.extend_from_slice(&end.to_le_bytes());
    }
    wide.push(b'a');
    wide.resize(wide.len() + 65536, b'z');
    let header = DictionaryHeader::parse(&wide, 3).unwrap();
    let (start, end) = header.value_range(&wide, 2).unwrap();
    assert_eq!(&wide[start..end], vec![b'z'; 65536]);

    // Reject an unchecked wire offset before adding the payload base.
    LittleEndian::write_u32(&mut wide[8..12], u32::MAX);
    let header = DictionaryHeader::parse(&wide, 3).unwrap();
    let (start, end) = header.value_range(&wide, 0).unwrap();
    assert_eq!(&wide[start..end], b"");
    header.value_range(&wide, 1).unwrap_err();
    header.value_range(&wide, 2).unwrap_err();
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
    assert_eq!(read_packed_at(&[1, 2, 3, 4], 1, 2).unwrap(), 0x0403);
    for (bytes, index, width) in [(&[1][..], 0, 2), (&[1], usize::MAX, 4), (&[1], 0, 3)] {
        read_packed_at(bytes, index, width).unwrap_err();
    }

    let fixtures: &[(u64, &[u8])] = &[
        (0, &[0]),
        (127, &[127]),
        (128, &[0x80, 1]),
        (16383, &[0xff, 0x7f]),
        (16384, &[0x80, 0x80, 1]),
        (0x0fff_ffff, &[0xff, 0xff, 0xff, 0x7f]),
        (0x1000_0000, &[0x80, 0x80, 0x80, 0x80, 1]),
        (u32::MAX as u64, &[0xff, 0xff, 0xff, 0xff, 0x0f]),
        (
            u64::MAX,
            &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 1],
        ),
    ];
    for &(value, expected) in fixtures {
        let mut encoded = Vec::new();
        put_var_u64(&mut encoded, value);
        assert_eq!(encoded, expected);
        assert_eq!(var_u64_len(value), expected.len());
        let mut cursor = 0;
        assert_eq!(decode_var_u64(expected, &mut cursor).unwrap(), value);
        assert_eq!(cursor, expected.len());
        if let Ok(value) = u32::try_from(value) {
            encoded.clear();
            put_var_u32(&mut encoded, value);
            assert_eq!(encoded, expected);
            assert_eq!(var_u32_len(value), expected.len());
            assert_eq!(decode_var_u32(expected, &mut 0).unwrap(), value);
        }
    }
    for bytes in [&[][..], &[0x80], &[0x80, 0], &[0x81, 0]] {
        decode_var_u32(bytes, &mut 0).unwrap_err();
        decode_var_u64(bytes, &mut 0).unwrap_err();
    }
    decode_var_u32(&[0xff, 0xff, 0xff, 0xff, 0x10], &mut 0).unwrap_err();
    decode_var_u64(
        &[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 2],
        &mut 0,
    )
    .unwrap_err();
    decode_var_u64(&[0xff; 11], &mut 0).unwrap_err();
    assert_eq!(ValueEncoding::from_wire(6), Some(ValueEncoding::Offset16));
    assert_eq!(ValueEncoding::from_wire(7), Some(ValueEncoding::Offset32));
    for removed_tag in [2, 3] {
        assert_eq!(ValueEncoding::from_wire(removed_tag), None);
    }
}

#[test]
fn byte_planes_keep_cumulative_column_ends_distinct_from_checkpoints() {
    let mut cumulative = Vec::new();
    encode_cumulative_value_ends_byte_planes(&mut cumulative, &[b"", b"a", b"bc"], 2).unwrap();
    assert_eq!(cumulative, [0, 1, 3, 0, 0, 0]);
    assert_eq!(
        read_column_value_end(&cumulative, 0, 3, 2, 0, 3).unwrap(),
        0
    );
    assert_eq!(
        read_column_value_end(&cumulative, 2, 3, 2, 1, 3).unwrap(),
        3
    );
    read_column_value_end(&cumulative, 1, 3, 2, 2, 3).unwrap_err();
    read_column_value_end(&cumulative, 2, 3, 2, 1, 2).unwrap_err();

    assert_eq!(
        read_end_range(&[1, 2, 3, 0, 0, 0], 1, 3, 2, 64).unwrap(),
        (1, 3)
    );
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
    for (index, range) in [(62, (124, 126)), (63, (126, 128)), (64, (128, 130))] {
        assert_eq!(read_end_range(&bounded, index, 65, 2, 64).unwrap(), range);
    }
    bounded[63] = 100;
    read_end_range(&bounded, 63, 65, 2, 64).unwrap_err();
    read_byte_plane_packed_at(&[0; 5], 0, 3, 2).unwrap_err();
    read_byte_plane_packed_at(&[], usize::MAX, 0, 2).unwrap_err();
    encode_bounded_ends_byte_planes(&mut Vec::new(), &[2, 1], 2).unwrap_err();

    let large = vec![b'x'; 65535];
    let values = [large.as_slice(), b"x"];
    encode_cumulative_value_ends_byte_planes(&mut Vec::new(), &values, 2).unwrap_err();
    cumulative.clear();
    encode_cumulative_value_ends_byte_planes(&mut cumulative, &values, 4).unwrap();
    assert_eq!(cumulative, [0xff, 0, 0xff, 0, 0, 1, 0, 0]);
    assert_eq!(
        read_column_value_end(&cumulative, 1, 2, 4, 65535, 65536).unwrap(),
        65536
    );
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
    assert_eq!(read_end_range(&output, 1, 3, 2, 64).unwrap(), (1, 3));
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
    // ID 2 is missing; ID 1 is NULL; ID 3 is a present empty value.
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
        directory: 4, // ID deltas: 1B, 1B, 2B.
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
