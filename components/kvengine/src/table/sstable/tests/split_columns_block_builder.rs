// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use tidb_query_datatype::codec::table::encode_row_key;

use super::*;
use crate::table::sstable::split_columns_block_codec::{
    RowV2MaterializationBuffer, SplitColumnsBlockView,
};

#[test]
fn test_encode_states_derives_consistent_bitmaps_ranks_and_count() {
    for row_count in [2usize, 7, 8, 9, 63, 64, 65, 127, 128, 129] {
        let states = (0..row_count)
            .map(|row| match row % 4 {
                0 => CellState::Value,
                1 => CellState::Null,
                _ => CellState::Absent,
            })
            .collect::<Vec<_>>();
        let (encoding, state, ranks, value_count) = encode_states(&states).unwrap();
        assert_eq!(encoding, StateEncoding::Bitmaps);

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
            row_count.div_ceil(RANK_CHECKPOINT_STRIDE) * COLUMN_RANK_ENTRY_LEN
        );
        for checkpoint in 0..row_count.div_ceil(RANK_CHECKPOINT_STRIDE) {
            let stored =
                LittleEndian::read_u32(&ranks[checkpoint * COLUMN_RANK_ENTRY_LEN..]) as usize;
            let checkpoint_row = checkpoint * RANK_CHECKPOINT_STRIDE;
            let expected = states[..checkpoint_row]
                .iter()
                .filter(|state| **state == CellState::Value)
                .count();
            assert_eq!(stored, expected);
        }
    }

    let all_values = vec![CellState::Value; 65];
    let (encoding, state, ranks, value_count) = encode_states(&all_values).unwrap();
    assert_eq!(encoding, StateEncoding::AllValue);
    assert!(state.is_empty());
    assert!(ranks.is_empty());
    assert_eq!(value_count, 65);

    let all_nulls = vec![CellState::Null; 65];
    let (encoding, state, ranks, value_count) = encode_states(&all_nulls).unwrap();
    assert_eq!(encoding, StateEncoding::AllNull);
    assert!(state.is_empty());
    assert!(ranks.is_empty());
    assert_eq!(value_count, 0);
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
        ranks_len: COLUMN_RANK_ENTRY_LEN,
        values_len: 2,
        inline_value_len: None,
    };

    encode_column(1, &states, &values, inconsistent_layout).unwrap_err();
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

    let max_encoded_len = 4 + MAX_DICTIONARY_COUNT * 8;
    let encoded = encode_dictionary_values(&values[..MAX_DICTIONARY_COUNT], max_encoded_len)
        .expect("u16::MAX dictionary entries must remain encodable");
    assert_eq!(encoded.len(), max_encoded_len);
    assert_eq!(LittleEndian::read_u16(&encoded), u16::MAX);

    let overflow_encoded_len = 4 + values.len() * 8;
    assert!(encode_dictionary_values(&values, overflow_encoded_len).is_none());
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
    assert!(!builder.size_runs[0].raw_fallback);
    assert_eq!(builder.size_runs[0].row_v2_cell_count, ROW_COUNT);
    assert_eq!(builder.row_v2_scratch.capacity(), cell_capacity);
    assert_eq!(
        builder.projected_cells_scratch.capacity(),
        projected_capacity
    );
    assert!(builder.row_v2_scratch.is_empty());
    assert!(builder.projected_cells_scratch.is_empty());
}

#[test]
fn test_raw_fallback_preserves_original_row_v2_bytes() {
    let row_with_value_bytes = [ROW_V2_VERSION, 0, 1, 0, 0, 0, 1, 1, 0, b'x'];
    let empty_row = [ROW_V2_VERSION, 0, 0, 0, 0, 0];
    let row_with_value = Value::new_with_version(&row_with_value_bytes, 2);
    let empty_row_value = Value::new_with_version(&empty_row, 1);
    let first_run_key = encode_row_key(1, 1);
    let fallback_run_key = encode_row_key(2, 1);
    let mut builder = SplitColumnsBlockBuilder::new();

    // Keep one columnized run before the run that crosses the row-count
    // workspace boundary.
    builder.add_entry(&first_run_key, row_with_value, None);
    builder.add_entry(&fallback_run_key, row_with_value, None);
    for _ in 1..u16::MAX as usize {
        builder.add_entry(&fallback_run_key, empty_row_value, None);
    }
    assert!(builder.error.is_none());
    assert!(!builder.size_runs[1].raw_fallback);

    // The next row makes the active run too large to columnize. Finish must
    // write every original RowV2 byte in that run through the raw stream.
    builder.add_entry(&fallback_run_key, empty_row_value, None);
    assert!(builder.error.is_none());
    assert!(builder.size_runs[1].raw_fallback);

    // A later valid RowV2 row remains raw once the run has fallen back.
    builder.add_entry(&fallback_run_key, row_with_value, None);
    assert!(builder.error.is_none());

    let mut body = Vec::new();
    builder.finish_into(&mut body).unwrap();
    let view = SplitColumnsBlockView::open(Bytes::from(body)).unwrap();
    assert_eq!(view.row_count(), u16::MAX as usize + 3);

    let first = view.row_entry(0).unwrap();
    assert_eq!(first.kind, RecordKind::RowV2Columns);
    let mut materialization = RowV2MaterializationBuffer::default();
    view.materialize_row_for_entry(first, first.value_len, &mut materialization)
        .unwrap();
    assert_eq!(materialization.value(), row_with_value_bytes);

    let first_raw = view.row_entry(1).unwrap();
    assert_eq!(first_raw.kind, RecordKind::RawValue);
    assert_eq!(view.raw_value(first_raw).unwrap(), row_with_value_bytes);
    let empty_raw = view.row_entry(2).unwrap();
    assert_eq!(empty_raw.kind, RecordKind::RawValue);
    assert_eq!(view.raw_value(empty_raw).unwrap(), empty_row);
    let last_raw = view.row_entry(view.row_count() - 1).unwrap();
    assert_eq!(last_raw.kind, RecordKind::RawValue);
    assert_eq!(view.raw_value(last_raw).unwrap(), row_with_value_bytes);
}
