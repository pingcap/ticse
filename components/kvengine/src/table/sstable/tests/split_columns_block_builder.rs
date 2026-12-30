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
    sstable::{
        split_columns_block_codec::{RowV2MaterializationBuffer, SplitColumnsBlockView},
        split_columns_encoding::BlockMode,
    },
};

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
    builder
        .finish_body_into(builder.layout, &builder.implicit_selected_ids, &mut body)
        .unwrap();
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
    builder
        .finish_body_into(builder.layout, &builder.implicit_selected_ids, &mut body)
        .unwrap();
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
        let comparison = hybrid_selector_builder(&rows);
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
fn test_columns_only_grouping_candidate_matches_baseline() {
    fn row(index: usize) -> Vec<u8> {
        let mut columns = vec![Column::new(1, ScalarValue::Bytes(Some(vec![b'Z'; 64])))];
        if index < 2 {
            let mut value = b"abcdefghijklmnop".to_vec();
            value.extend((0..4080).map(|offset| (offset + index) as u8));
            columns.push(Column::new(2, ScalarValue::Bytes(Some(value))));
        }
        let mut encoded = Vec::new();
        encoded
            .write_row(&mut EvalContext::default(), columns)
            .unwrap();
        encoded
    }

    let rows = (0..64).map(row).collect::<Vec<_>>();
    for (compression, level) in [(LZ4_COMPRESSION, 0), (ZSTD_COMPRESSION, 3)] {
        let mut builder = hybrid_selector_builder(&rows);
        builder
            .prepare_finish(compression, level, usize::MAX)
            .unwrap();

        assert!(matches!(builder.layout, Some(HybridLayout::ImplicitMixed)));
        assert_eq!(builder.implicit_selected_ids, vec![1]);
        assert_prepared_hybrid_body_matches_layout(&builder, compression, level);
        assert_hybrid_selector_rows(&builder, &rows);

        let comparison = hybrid_selector_builder(&rows);
        let (_, empty_ids) = comparison
            .encode_layout_candidate(
                Some(HybridLayout::ColumnsOnly),
                &[],
                compression,
                level,
                usize::MAX,
            )
            .unwrap()
            .unwrap();
        let (_, all_ids) = comparison
            .encode_layout_candidate(
                Some(HybridLayout::ColumnsOnly),
                &[1, 2],
                compression,
                level,
                usize::MAX,
            )
            .unwrap()
            .unwrap();
        assert_eq!(empty_ids, all_ids);
    }
}

fn sparse_single_field_rows(count: usize) -> Vec<Vec<u8>> {
    (0..count)
        .map(|i| {
            let column = Column::new(
                (i % 3 + 1) as i64,
                ScalarValue::Bytes(Some((i as u64).to_le_bytes().to_vec())),
            );
            let mut row = Vec::new();
            row.write_row(&mut EvalContext::default(), vec![column])
                .unwrap();
            row
        })
        .collect()
}

#[test]
fn test_sparse_fallback_requires_minimum_row_savings() {
    // One field per row saves four bytes inline, but probing all three
    // columns would visit twice as many missing fields as present fields.
    for (count, compression, expected) in [
        (7, NO_COMPRESSION, None),
        (8, NO_COMPRESSION, Some(HybridLayout::RowsOnly)),
        // Saving 32 bytes before compression does not guarantee the same gain after it.
        (8, LZ4_COMPRESSION, None),
    ] {
        let rows = sparse_single_field_rows(count);
        let mut builder = hybrid_selector_builder(&rows);
        assert!(builder.layout == Some(HybridLayout::ColumnsOnly));
        builder.prepare_finish(compression, 0, usize::MAX).unwrap();
        assert!(
            builder.layout == expected,
            "count {}, compression {}",
            count,
            compression
        );
        assert_hybrid_selector_rows(&builder, &rows);
    }
}

#[test]
fn test_sparse_fallback_respects_raw_size_and_hard_limit() {
    // Empty values still need row offsets in RowsOnly. They make the
    // uncompressed sizes order as ColumnsOnly < Raw < RowsOnly.
    let mut rows = sparse_single_field_rows(45);
    rows.resize(180, Vec::new());
    let build = || {
        let mut builder = hybrid_selector_builder(&rows);
        builder.patch_last_old_version(1);
        assert!(builder.layout == Some(HybridLayout::ColumnsOnly));
        builder
    };
    let reference = build();
    let mut raw = Vec::new();
    reference.finish_body_into(None, &[], &mut raw).unwrap();
    let mut inline = Vec::new();
    reference
        .finish_body_into(Some(HybridLayout::RowsOnly), &[], &mut inline)
        .unwrap();
    assert!(reference.uncompressed_size() < raw.len() && raw.len() < inline.len());

    for (limit, expected) in [
        (usize::MAX, None),
        (raw.len(), None),
        (raw.len() - 1, Some(HybridLayout::ColumnsOnly)),
    ] {
        let mut builder = build();
        builder.prepare_finish(NO_COMPRESSION, 0, limit).unwrap();
        assert!(builder.layout == expected, "limit {}", limit);
        assert!(builder.uncompressed_size() <= limit);
        assert_hybrid_selector_rows(&builder, &rows);
    }

    // The same inline records compress better than Raw with LZ4.
    let mut builder = build();
    builder
        .prepare_finish(LZ4_COMPRESSION, 0, usize::MAX)
        .unwrap();
    let mut compressed_raw = Vec::new();
    encode_block_body(&raw, LZ4_COMPRESSION, 0, &mut compressed_raw).unwrap();
    assert!(builder.layout == Some(HybridLayout::RowsOnly));
    assert_prepared_hybrid_body_matches_layout(&builder, LZ4_COMPRESSION, 0);
    assert!(
        builder.prepared_encoded_body.as_ref().unwrap().len() + MIN_TRANSFORM_SAVINGS_BYTES
            <= compressed_raw.len()
    );
}

#[test]
fn test_candidate_evaluation_does_not_mutate_selection_state() {
    let rows = hybrid_selector_rows("prefix_sparse", 8, 8);
    let mut builder = hybrid_selector_builder(&rows);
    builder.set_row_baseline_for_test().unwrap();
    let initial_layout = builder.layout;
    let initial_ids = builder.implicit_selected_ids.clone();
    let initial_prepared = builder.prepared_encoded_body.clone();

    assert!(
        builder
            .encode_layout_candidate(initial_layout, &initial_ids, LZ4_COMPRESSION, 0, 0,)
            .unwrap()
            .is_none()
    );
    assert!(builder.layout == initial_layout);
    assert_eq!(builder.implicit_selected_ids, initial_ids);
    assert_eq!(builder.prepared_encoded_body, initial_prepared);

    builder
        .encode_layout_candidate(initial_layout, &initial_ids, LZ4_COMPRESSION, 0, usize::MAX)
        .unwrap()
        .unwrap();
    assert!(builder.layout == initial_layout);
    assert_eq!(builder.implicit_selected_ids, initial_ids);
    assert_eq!(builder.prepared_encoded_body, initial_prepared);
}

#[test]
fn test_first_dictionary_repeat_reuses_projected_overlap() {
    fn apply_value(stats: &mut ColumnSizeStats, value: &[u8]) {
        let cell = CellSpan {
            id: 1,
            state: CellState::Value,
            value_start: 0,
            value_len: u32::try_from(value.len()).unwrap(),
        };
        let projected = stats.projected(Some((&cell, value))).unwrap();
        stats.apply_projected(&cell, value, projected).unwrap();
    }

    let mut stats = ColumnSizeStats::default();
    apply_value(&mut stats, b"prefix-alpha");
    apply_value(&mut stats, b"prefix-beta");

    let projected = stats
        .projected(Some((
            &CellSpan {
                id: 1,
                state: CellState::Value,
                value_start: 0,
                value_len: 12,
            },
            b"prefix-alpha",
        )))
        .unwrap();
    assert!(projected.dictionary_enabled);
    let expected_overlap = projected.dictionary_overlap;
    stats
        .apply_projected(
            &CellSpan {
                id: 1,
                state: CellState::Value,
                value_start: 0,
                value_len: 12,
            },
            b"prefix-alpha",
            projected,
        )
        .unwrap();

    assert!(stats.distinct_values.is_repeated());
    assert_eq!(stats.dictionary_overlap, expected_overlap);

    apply_value(&mut stats, b"prefix-gamma");
    assert!(stats.dictionary_overlap >= expected_overlap);
}

#[test]
fn test_hybrid_selector_preserves_winner_when_grouping_exceeds_size_limit() {
    // Alternating lengths keep the plain mixed layout larger while grouping
    // still saves enough compressed bytes to cover cumulative offset metadata.
    let rows = hybrid_selector_rows("prefix_sparse_alternating", 8, 128);
    for (compression, level) in [(LZ4_COMPRESSION, 0), (ZSTD_COMPRESSION, 3)] {
        let comparison = hybrid_selector_builder(&rows);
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

        let comparison = hybrid_selector_builder(&rows);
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
