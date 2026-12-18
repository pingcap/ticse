// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use tidb_query_datatype::{
    codec::{
        data_type::ScalarValue,
        row::v2::encoder_for_test::{Column, RowEncoder},
        table::encode_row_key,
    },
    expr::EvalContext,
};

use super::*;
use crate::table::{
    LZ4_COMPRESSION, NO_COMPRESSION, ZSTD_COMPRESSION,
    sstable::split_columns_block_codec::{
        BlockMode, RowV2MaterializationBuffer, SplitColumnsBlockView,
    },
};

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
            (row_count.div_ceil(RANK_CHECKPOINT_STRIDE) - 1) * COLUMN_RANK_ENTRY_LEN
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

    let mut nearly_full = vec![CellState::Value; u16::MAX as usize];
    *nearly_full.last_mut().unwrap() = CellState::Null;
    let (_, ranks, value_count) = encode_states(&nearly_full, StateEncoding::ValueOrNull).unwrap();
    assert_eq!(value_count, u32::from(u16::MAX) - 1);
    assert_eq!(LittleEndian::read_u16(&ranks[ranks.len() - 2..]), 65472);

    // A NULL before the last checkpoint reduces its stored rank by one.
    let last = nearly_full.len() - 1;
    nearly_full.swap(0, last);
    let (_, ranks, _) = encode_states(&nearly_full, StateEncoding::ValueOrNull).unwrap();
    assert_eq!(ranks.len(), 2046);
    assert_eq!(LittleEndian::read_u16(&ranks[ranks.len() - 2..]), 65471);
    nearly_full.push(CellState::Absent);
    encode_states(&nearly_full, StateEncoding::Bitmaps).unwrap_err();
    assert!(bitmap_state_sizes(nearly_full.len(), 2, 1).is_err());
    encode_states(
        &vec![CellState::Value; u16::MAX as usize + 1],
        StateEncoding::AllValue,
    )
    .unwrap_err();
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

#[test]
fn test_column_directory_omits_derivable_lengths_and_uniform_counts() {
    let layouts = [
        ColumnEncodingLayout {
            state_encoding: StateEncoding::AllNull,
            value_encoding: ValueEncoding::NoValues,
            value_count: 0,
            aux: 0,
            state_len: 0,
            ranks_len: 0,
            values_len: 0,
            inline_value_len: None,
        },
        ColumnEncodingLayout {
            state_encoding: StateEncoding::AllValue,
            value_encoding: ValueEncoding::FixedWidth,
            value_count: 3,
            aux: 2,
            state_len: 0,
            ranks_len: 0,
            values_len: 6,
            inline_value_len: None,
        },
        ColumnEncodingLayout {
            state_encoding: StateEncoding::Bitmaps,
            value_encoding: ValueEncoding::FixedWidth,
            value_count: 1,
            aux: 1,
            state_len: 2,
            ranks_len: 0,
            values_len: 1,
            inline_value_len: None,
        },
    ];
    let columns = [
        encode_column(None, 1, &[CellState::Null; 3], &[], layouts[0]).unwrap(),
        encode_column(
            None,
            2,
            &[CellState::Value; 3],
            &[b"ab", b"cd", b"ef"],
            layouts[1],
        )
        .unwrap(),
        encode_column(
            None,
            3,
            &[CellState::Value, CellState::Absent, CellState::Null],
            &[b"q"],
            layouts[2],
        )
        .unwrap(),
    ];
    let mut directory = Vec::new();
    let mut area = Vec::new();
    encode_column_run(&columns, &mut directory, &mut area).unwrap();
    // ID delta + state/value tag; fixed-width aux; count only for the bitmap
    // column. No state length, rank length or fixed payload length is stored.
    assert_eq!(directory, [1, 1, 1, 0x44, 2, 1, 0x46, 1, 1]);
    assert_eq!(area, [b'a', b'c', b'e', b'b', b'd', b'f', 1, 4, b'q']);
    let sizes = layouts.map(|layout| column_layout_sizes(layout).unwrap());
    assert_eq!(
        sizes.iter().map(|size| size.directory + 1).sum::<usize>(),
        directory.len()
    );
    assert_eq!(
        sizes
            .iter()
            .zip(layouts.iter())
            .map(|(size, layout)| size.column_area + layout.state_len + layout.ranks_len)
            .sum::<usize>(),
        area.len()
    );
}

#[test]
fn test_projection_tracks_uniform_columns_becoming_sparse_across_count_widths() {
    let mut builder = SplitColumnsBlockBuilder::new();
    let mut rows = Vec::new();
    for row in 0..132usize {
        let mut columns = Vec::new();
        if row != 127 {
            columns.push(Column::new(
                1,
                ScalarValue::Bytes((row != 128).then(|| (row as u16).to_le_bytes().to_vec())),
            ));
        }
        if row != 129 {
            columns.push(Column::new(
                2,
                ScalarValue::Bytes((row == 128).then(|| b"first-value".to_vec())),
            ));
        }
        columns.push(Column::new(
            3,
            ScalarValue::Bytes(Some((row as u16).to_le_bytes().to_vec())),
        ));
        columns.push(Column::new(4, ScalarValue::Bytes(None)));
        // Omit the first row of a new rank group, then introduce a value
        // after another 63 NULLs. The column acquires both rank checkpoints
        // and a count only when it first contains a value.
        if row != 64 {
            columns.push(Column::new(
                5,
                ScalarValue::Bytes((row == 128).then(Vec::new)),
            ));
        }
        let mut encoded = Vec::new();
        encoded
            .write_row(&mut EvalContext::default(), columns)
            .unwrap();
        builder.add_entry(
            &encode_row_key(1, row as i64 + 1),
            Value::new_with_version(&encoded, 1),
            None,
        );
        rows.push(encoded);
        let mut body = Vec::new();
        builder.finish_into(&mut body).unwrap();
        assert_eq!(builder.uncompressed_size(), body.len(), "row {row}");
        if matches!(row, 0 | 63 | 64 | 126 | 127 | 128 | 129 | 131) {
            // Reprojection without a pending row must preserve the counters.
            assert_eq!(
                builder.body_size(None, &mut Vec::new()).unwrap().body,
                body.len()
            );
            assert_hybrid_selector_rows(&builder, &rows);
        }
    }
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
}

#[test]
fn test_row_v2_workspace_does_not_grow_with_block_cell_count() {
    const ROW_COUNT: usize = 4096;

    let row_bytes = [ROW_V2_VERSION, 0, 1, 0, 0, 0, 1, 1, 0, b'x'];
    let row = Value::new_with_version(&row_bytes, 1);
    let key = encode_row_key(1, 1);
    let mut builder = SplitColumnsBlockBuilder::new();

    builder.add_entry(&key, row, None);
    assert!(builder.error.is_none());
    let cell_capacity = builder.row_v2_scratch.capacity();
    let projected_capacity = builder.projected_cells_scratch.capacity();
    assert!(cell_capacity > 0);
    assert!(projected_capacity > 0);

    for _ in 1..ROW_COUNT {
        builder.add_entry(&key, row, None);
    }

    assert!(builder.error.is_none());
    assert_eq!(builder.row_v2_scratch.capacity(), cell_capacity);
    assert_eq!(
        builder.projected_cells_scratch.capacity(),
        projected_capacity
    );
    assert!(builder.row_v2_scratch.is_empty());
    assert!(builder.projected_cells_scratch.is_empty());

    let mut body = Vec::new();
    builder.finish_into(&mut body).unwrap();
    let parameter = LittleEndian::read_u32(&body[HEADER_MODE_PARAMETER_OFFSET..]);
    let view = SplitColumnsBlockView::open(Bytes::from(body)).unwrap();
    assert_eq!(view.row_count(), ROW_COUNT);
    assert_eq!(view.block_mode(), BlockMode::Hybrid);
    assert!(parameter >> 8 > 0);
    assert_eq!(parameter & 0xff, 0);
}

#[test]
fn test_mixed_table_raw_mode_preserves_original_row_v2_bytes() {
    let row_with_value_bytes = [ROW_V2_VERSION, 0, 1, 0, 0, 0, 1, 1, 0, b'x'];
    let empty_row = [ROW_V2_VERSION, 0, 0, 0, 0, 0];
    let row_with_value = Value::new_with_version(&row_with_value_bytes, 2);
    let empty_row_value = Value::new_with_version(&empty_row, 1);
    let first_table_key = encode_row_key(1, 1);
    let second_table_key = encode_row_key(2, 1);
    let mut builder = SplitColumnsBlockBuilder::new();

    builder.add_entry(&first_table_key, row_with_value, None);
    builder.add_entry(&second_table_key, empty_row_value, None);
    builder.add_entry(&second_table_key, row_with_value, None);
    assert!(builder.error.is_none());

    let mut body = Vec::new();
    builder.finish_into(&mut body).unwrap();
    let view = SplitColumnsBlockView::open(Bytes::from(body)).unwrap();
    assert_eq!(view.row_count(), 3);
    assert_eq!(view.block_mode(), BlockMode::Raw);

    let first_raw = view.row_entry(0).unwrap();
    assert_eq!(first_raw.kind, RecordKind::RawValue);
    assert_eq!(view.raw_value(first_raw).unwrap(), row_with_value_bytes);
    let empty_raw = view.row_entry(1).unwrap();
    assert_eq!(empty_raw.kind, RecordKind::RawValue);
    assert_eq!(view.raw_value(empty_raw).unwrap(), empty_row);
    let last_raw = view.row_entry(2).unwrap();
    assert_eq!(last_raw.kind, RecordKind::RawValue);
    assert_eq!(view.raw_value(last_raw).unwrap(), row_with_value_bytes);
}

const ORACLE_COLUMN_IDS: [u32; 4] = [1, 3, 7, 11];

fn mixed_bits(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94d0_49bb_1331_11eb);
    value ^ (value >> 31)
}

fn hybrid_selector_rows(shape: &str, prefix_len: usize, row_count: usize) -> Vec<Vec<u8>> {
    (0..row_count)
        .map(|row| {
            let mut columns = Vec::new();
            for (index, id) in ORACLE_COLUMN_IDS.iter().copied().enumerate() {
                let seed = mixed_bits(((row as u64 + 1) << 8) | u64::from(id));
                let present = match shape {
                    "prefix_sparse" | "prefix_sparse_alternating" => {
                        index == 0 || seed.is_multiple_of(8)
                    }
                    "sparse_unique" => {
                        index == row % ORACLE_COLUMN_IDS.len() || seed.is_multiple_of(8)
                    }
                    _ => true,
                };
                if !present {
                    continue;
                }
                let value = if shape == "null_majority" && !seed.is_multiple_of(4) {
                    None
                } else if matches!(shape, "prefix_sparse" | "prefix_sparse_alternating")
                    && index == 0
                {
                    let prefix = b"account/clearing/broker/settlement/";
                    let mut value = prefix
                        .iter()
                        .copied()
                        .cycle()
                        .take(prefix_len)
                        .collect::<Vec<_>>();
                    value.extend_from_slice(format!("{row:06}/").as_bytes());
                    let suffix_len = if shape == "prefix_sparse_alternating" {
                        2 * (row % 2)
                    } else {
                        row % 17
                    };
                    value.extend(std::iter::repeat_n(b'x', suffix_len));
                    Some(value)
                } else {
                    // Deterministic low-repeat printable bytes. The varying
                    // lengths keep the column offset costs visible.
                    let len = 12 + (seed as usize % 41);
                    let value = (0..len)
                        .map(|offset| {
                            b'!' + (mixed_bits(seed.wrapping_add(offset as u64)) % 90) as u8
                        })
                        .collect();
                    Some(value)
                };
                columns.push(Column::new(i64::from(id), ScalarValue::Bytes(value)));
            }
            let mut encoded = Vec::new();
            encoded
                .write_row(&mut EvalContext::default(), columns)
                .unwrap();
            encoded
        })
        .collect()
}

fn assert_hybrid_selector_rows(builder: &SplitColumnsBlockBuilder, rows: &[Vec<u8>]) {
    let mut body = Vec::new();
    builder.finish_body_into(&mut body).unwrap();
    let view = SplitColumnsBlockView::open(Bytes::from(body)).unwrap();
    let mut buffer = RowV2MaterializationBuffer::default();
    for (index, expected) in rows.iter().enumerate() {
        let entry = view.row_entry(index).unwrap();
        if entry.kind == RecordKind::RawValue {
            assert_eq!(view.raw_value(entry).unwrap(), expected);
        } else {
            assert_eq!(entry.kind, RecordKind::RowV2Columns);
            view.materialize_row_for_entry(entry, &mut buffer).unwrap();
            assert_eq!(buffer.value(), expected);
        }
    }
}

fn hybrid_selector_builder(rows: &[Vec<u8>]) -> SplitColumnsBlockBuilder {
    let mut builder = SplitColumnsBlockBuilder::new();
    for (index, row) in rows.iter().enumerate() {
        builder.add_entry(
            &encode_row_key(1, index as i64 + 1),
            Value::new_with_version(row, 1),
            None,
        );
    }
    assert!(builder.error.is_none());
    builder
}

fn assert_prepared_hybrid_body_matches_layout(
    builder: &SplitColumnsBlockBuilder,
    compression: u8,
    level: i32,
) {
    let mut body = Vec::new();
    builder.finish_body_into(&mut body).unwrap();
    assert_eq!(body.len(), builder.estimated_body_size);
    let mut encoded = Vec::new();
    encode_block_body(&body, compression, level, &mut encoded).unwrap();
    assert_eq!(
        builder.prepared_encoded_body.as_deref(),
        Some(encoded.as_slice())
    );
}

#[test]
fn inline_savings_exclude_rejected_rows_and_account_for_varint_widths() {
    let mut columns: Vec<_> = (63..190)
        .map(|id| Column::new(id, ScalarValue::Bytes(None)))
        .collect();
    columns.push(Column::new(190, ScalarValue::Bytes(Some(vec![42; 8]))));
    let mut row = Vec::new();
    row.write_row(&mut EvalContext::default(), columns).unwrap();

    let mut builder = hybrid_selector_builder(std::slice::from_ref(&row));
    let key = encode_row_key(1, 2);
    let value = Value::new_with_version(&row, 1);
    assert!(matches!(
        builder.try_add_entry(&key, value, None, 1, true).unwrap(),
        BlockAdmission::Rotate
    ));
    builder.add_entry(&key, value, None);
    assert!(builder.error.is_none());

    // Only two rows were accepted. Removing a field shrinks the count from
    // 128 to 127. Removing ID 63 also widens the next delta from 1 to 64.
    let stats = &builder.size_model.as_ref().unwrap().columns;
    assert_eq!(stats[&63].inline_saved_bytes, 2);
    assert_eq!(stats[&190].inline_saved_bytes, 2 * (1 + 1 + 1 + 8));
}

#[test]
fn test_hybrid_selector_preserves_empty_rows_among_column_values() {
    let row = vec![ROW_V2_VERSION, 0, 1, 0, 0, 0, 1, 1, 0, b'x'];
    let empty = vec![ROW_V2_VERSION, 0, 0, 0, 0, 0];
    let mut rows = vec![row; 64];
    for index in [0, 31, 63] {
        rows[index] = empty.clone();
    }

    for (compression, level) in [
        (NO_COMPRESSION, 0),
        (LZ4_COMPRESSION, 0),
        (ZSTD_COMPRESSION, 3),
    ] {
        let mut builder = hybrid_selector_builder(&rows);
        // Exercise normal finalization, including automatic column selection.
        builder
            .prepare_finish(compression, level, usize::MAX)
            .unwrap();
        assert!(builder.layout.is_some());
        assert_hybrid_selector_rows(&builder, &rows);
    }
}

#[test]
fn test_hybrid_selector_accepts_compression_gain_despite_larger_plain_body() {
    // Alternating lengths keep the plain mixed layout larger while grouping
    // still saves enough compressed bytes to cover cumulative offset metadata.
    let rows = hybrid_selector_rows("prefix_sparse_alternating", 8, 128);
    for (compression, level) in [(LZ4_COMPRESSION, 0), (ZSTD_COMPRESSION, 3)] {
        let mut comparison = hybrid_selector_builder(&rows);
        let (row_size, row_encoded) = comparison
            .encode_layout_candidate(
                Some(HybridLayout::RowsOnly),
                &[],
                compression,
                level,
                usize::MAX,
            )
            .unwrap()
            .unwrap();
        let (mixed_size, mixed_encoded) = comparison
            .encode_layout_candidate(
                Some(HybridLayout::ImplicitMixed),
                &[1],
                compression,
                level,
                usize::MAX,
            )
            .unwrap()
            .unwrap();
        assert!(mixed_size > row_size);
        assert!(mixed_encoded.len() + MIN_TRANSFORM_SAVINGS_BYTES <= row_encoded.len());

        let mut builder = hybrid_selector_builder(&rows);
        let (positive, grouping) = builder.implicit_column_choices(compression).unwrap();
        assert!(positive.is_empty());
        assert_eq!(grouping, vec![(1, 0)]);
        builder
            .choose_final_layout(compression, level, usize::MAX)
            .unwrap();
        assert!(matches!(builder.layout, Some(HybridLayout::ImplicitMixed)));
        assert_eq!(builder.implicit_selected_ids, vec![1]);
        assert_eq!(
            builder.prepared_encoded_body.as_deref(),
            Some(mixed_encoded.as_slice())
        );
        assert_prepared_hybrid_body_matches_layout(&builder, compression, level);
        assert_hybrid_selector_rows(&builder, &rows);
    }

    let mut builder = hybrid_selector_builder(&rows);
    let (positive, grouping) = builder.implicit_column_choices(NO_COMPRESSION).unwrap();
    assert!(positive.is_empty());
    assert!(grouping.is_empty());
    builder
        .choose_final_layout(NO_COMPRESSION, 0, usize::MAX)
        .unwrap();
    assert!(matches!(builder.layout, Some(HybridLayout::RowsOnly)));
    assert!(builder.implicit_selected_ids.is_empty());
    assert_hybrid_selector_rows(&builder, &rows);
}

#[test]
fn test_hybrid_selector_preserves_winner_when_grouping_exceeds_size_limit() {
    // Alternating lengths keep the plain mixed layout larger while grouping
    // still saves enough compressed bytes to cover cumulative offset metadata.
    let rows = hybrid_selector_rows("prefix_sparse_alternating", 8, 128);
    for (compression, level) in [(LZ4_COMPRESSION, 0), (ZSTD_COMPRESSION, 3)] {
        let mut comparison = hybrid_selector_builder(&rows);
        let (row_size, row_encoded) = comparison
            .encode_layout_candidate(
                Some(HybridLayout::RowsOnly),
                &[],
                compression,
                level,
                usize::MAX,
            )
            .unwrap()
            .unwrap();
        let (mixed_size, mixed_encoded) = comparison
            .encode_layout_candidate(
                Some(HybridLayout::ImplicitMixed),
                &[1],
                compression,
                level,
                usize::MAX,
            )
            .unwrap()
            .unwrap();
        assert!(mixed_size > row_size);
        assert!(mixed_encoded.len() + MIN_TRANSFORM_SAVINGS_BYTES <= row_encoded.len());

        let mut builder = hybrid_selector_builder(&rows);
        let (positive, grouping) = builder.implicit_column_choices(compression).unwrap();
        assert!(positive.is_empty());
        assert_eq!(grouping, vec![(1, 0)]);
        builder
            .choose_final_layout(compression, level, row_size)
            .unwrap();
        assert!(matches!(builder.layout, Some(HybridLayout::RowsOnly)));
        assert!(builder.implicit_selected_ids.is_empty());
        assert_eq!(
            builder.prepared_encoded_body.as_deref(),
            Some(row_encoded.as_slice())
        );
        assert_prepared_hybrid_body_matches_layout(&builder, compression, level);
        assert_hybrid_selector_rows(&builder, &rows);
    }
}

#[test]
fn test_hybrid_selector_preserves_winner_without_sufficient_compression_gain() {
    let rows = hybrid_selector_rows("prefix_sparse", 8, 8);
    for (compression, level) in [(LZ4_COMPRESSION, 0), (ZSTD_COMPRESSION, 3)] {
        let mut builder = hybrid_selector_builder(&rows);
        // Use a valid row-only starting candidate to isolate the compressed
        // gain threshold from baseline size selection.
        builder.set_row_baseline_for_test().unwrap();
        let initial_layout = builder.layout;
        let (positive, grouping) = builder.implicit_column_choices(compression).unwrap();
        assert!(positive.is_empty());
        assert!(!grouping.is_empty());
        assert!(!matches!(initial_layout, Some(HybridLayout::ColumnsOnly)));

        let mut comparison = hybrid_selector_builder(&rows);
        let (_, baseline_encoded) = comparison
            .encode_layout_candidate(initial_layout, &[], compression, level, usize::MAX)
            .unwrap()
            .unwrap();
        let mut extended = Vec::new();
        builder
            .extend_implicit_columns(&mut extended, grouping.into_iter())
            .unwrap();
        assert!(!extended.is_empty());
        let (_, candidate_encoded) = comparison
            .encode_layout_candidate(
                Some(HybridLayout::ImplicitMixed),
                &extended,
                compression,
                level,
                usize::MAX,
            )
            .unwrap()
            .unwrap();
        assert!(candidate_encoded.len() + MIN_TRANSFORM_SAVINGS_BYTES > baseline_encoded.len());

        builder
            .choose_final_layout(compression, level, usize::MAX)
            .unwrap();
        assert!(builder.layout == initial_layout);
        assert!(builder.implicit_selected_ids.is_empty());
        assert_eq!(
            builder.prepared_encoded_body.as_deref(),
            Some(baseline_encoded.as_slice())
        );
        assert_prepared_hybrid_body_matches_layout(&builder, compression, level);
        assert_hybrid_selector_rows(&builder, &rows);
    }
}

/// Exhaustively measures tiny column sets; this is an offline selector oracle,
/// not a timing benchmark or an assumption that the heuristic is optimal.
#[test]
#[ignore]
fn oracle_hybrid_compressed_column_subsets() {
    let mut counterexamples = 0;
    for (shape, prefix_len) in [
        ("prefix_sparse", 8),
        ("prefix_sparse", 32),
        ("prefix_sparse", 80),
        ("dense_unique", 0),
        ("null_majority", 0),
        ("sparse_unique", 0),
    ] {
        for row_count in [32, 128, 256] {
            let rows = hybrid_selector_rows(shape, prefix_len, row_count);
            for (codec, compression, level) in
                [("lz4", LZ4_COMPRESSION, 0), ("zstd3", ZSTD_COMPRESSION, 3)]
            {
                let mut builder = hybrid_selector_builder(&rows);
                let (choices, grouping_choices) =
                    builder.implicit_column_choices(compression).unwrap();
                builder
                    .choose_final_layout(compression, level, usize::MAX)
                    .unwrap();
                let chosen_layout = builder.layout;
                let chosen_ids = builder.implicit_selected_ids.clone();
                let chosen_mask = match chosen_layout {
                    None => None,
                    Some(HybridLayout::RowsOnly) => Some(0),
                    Some(HybridLayout::ColumnsOnly) => {
                        Some((1usize << ORACLE_COLUMN_IDS.len()) - 1)
                    }
                    Some(HybridLayout::ImplicitMixed) => Some(
                        ORACLE_COLUMN_IDS
                            .iter()
                            .enumerate()
                            .fold(0, |mask, (index, id)| {
                                mask | (usize::from(chosen_ids.contains(id)) << index)
                            }),
                    ),
                };
                let (_, chosen_encoded) = builder
                    .encode_layout_candidate(
                        chosen_layout,
                        &chosen_ids,
                        compression,
                        level,
                        usize::MAX,
                    )
                    .unwrap()
                    .unwrap();
                assert_hybrid_selector_rows(&builder, &rows);

                let (_, raw_encoded) = builder
                    .encode_layout_candidate(None, &[], compression, level, usize::MAX)
                    .unwrap()
                    .unwrap();
                assert_hybrid_selector_rows(&builder, &rows);
                let mut best = (None, raw_encoded.len());
                let mut candidates = Vec::new();
                for mask in 0..(1usize << ORACLE_COLUMN_IDS.len()) {
                    let ids = ORACLE_COLUMN_IDS
                        .iter()
                        .enumerate()
                        .filter_map(|(index, &id)| (mask & (1 << index) != 0).then_some(id))
                        .collect::<Vec<_>>();
                    let layout = if ids.is_empty() {
                        HybridLayout::RowsOnly
                    } else if ids.len() == ORACLE_COLUMN_IDS.len() {
                        HybridLayout::ColumnsOnly
                    } else {
                        HybridLayout::ImplicitMixed
                    };
                    let (plain, encoded) = builder
                        .encode_layout_candidate(Some(layout), &ids, compression, level, usize::MAX)
                        .unwrap()
                        .unwrap();
                    assert_hybrid_selector_rows(&builder, &rows);
                    candidates.push((plain, encoded.len()));
                    if encoded.len() < best.1 {
                        best = (Some(mask), encoded.len());
                    }
                }
                println!(
                    "ORACLE shape={shape} prefix={prefix_len} rows={row_count} codec={codec} \
                     ids={ORACLE_COLUMN_IDS:?} choices={choices:?} grouping={grouping_choices:?} chosen={chosen_mask:?}/{} raw={} \
                     best={:?}/{} regret={} candidates_plain_encoded={candidates:?}",
                    chosen_encoded.len(),
                    raw_encoded.len(),
                    best.0,
                    best.1,
                    chosen_encoded.len() - best.1,
                );
                for (index, id) in ORACLE_COLUMN_IDS.iter().enumerate() {
                    let singleton = candidates[1 << index];
                    let raw_gain = candidates[0].0 as i64 - singleton.0 as i64;
                    let compressed_gain = candidates[0].1 as i64 - singleton.1 as i64;
                    if raw_gain <= 0 && compressed_gain > 0 {
                        counterexamples += 1;
                        println!(
                            "COUNTEREXAMPLE shape={shape} prefix={prefix_len} rows={row_count} \
                             codec={codec} column={id} raw_gain={raw_gain} \
                             compressed_gain={compressed_gain} selected={}",
                            choices.contains(id),
                        );
                    }
                }
            }
        }
    }
    println!("ORACLE nonpositive_raw_gain_compression_wins={counterexamples}");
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
