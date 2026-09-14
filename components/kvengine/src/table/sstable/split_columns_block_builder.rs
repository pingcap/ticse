// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Writer for the SplitColumnsBlock format.

use std::{
    cmp::Ordering,
    collections::BTreeMap,
    convert::TryFrom,
    ops::Bound::{Excluded, Included, Unbounded},
};

use byteorder::{ByteOrder, LittleEndian};
use collections::HashMap;
use tidb_query_datatype::codec::{
    row::v2::{CODEC_VERSION as ROW_V2_VERSION, RowSlice},
    table::{check_record_key, decode_table_id},
};

use super::{
    BlockFormat,
    builder::{BlockAdmission, BlockBuilder, BuilderImpl, EntrySlice, key_diff_idx},
    split_columns_block_codec::{
        BLOB_REF_WIRE_LEN, COLUMN_HAS_AUX, COLUMN_INLINE_VALUE, COLUMN_RANK_ENTRY_LEN,
        COLUMN_VALUE_SHIFT, HAS_BLOB_REFS_FLAG, HAS_COLUMNS_FLAG, HAS_OLD_VERSIONS_FLAG,
        HAS_USER_METAS_FLAG, HEADER_BLOB_REFS_OFFSET, HEADER_BODY_LEN_OFFSET,
        HEADER_COLUMN_AREA_OFFSET, HEADER_COLUMN_DIRECTORY_OFFSET, HEADER_COMMON_PREFIX_LEN_OFFSET,
        HEADER_FLAGS_OFFSET, HEADER_KEY_END_WIDTH_OFFSET, HEADER_KEY_SUFFIXES_OFFSET, HEADER_LEN,
        HEADER_MAGIC_OFFSET, HEADER_OLD_VERSIONS_OFFSET, HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET,
        HEADER_RAW_VALUES_OFFSET, HEADER_ROW_AREA_OFFSET, HEADER_ROW_COUNT_OFFSET,
        HEADER_TABLE_COUNT_OFFSET, HEADER_TABLE_DIRECTORY_OFFSET, HEADER_USER_META_MODE_OFFSET,
        HEADER_USER_METAS_OFFSET, HEADER_VERSION_BASE_OFFSET, HEADER_VERSION_WIDTH_OFFSET,
        KNOWN_META_BITS, MAX_COLUMN_STATE_CELLS, MAX_COLUMNIZED_INPUT_BYTES,
        RANK_CHECKPOINT_STRIDE, ROW_RANK_ENTRY_LEN, ROW_TAG_HAS_OLD_VERSION, RecordKind,
        RowV2CellState as CellState, RowV2ColumnStateEncoding as StateEncoding,
        RowV2ColumnValueEncoding as ValueEncoding, SPLIT_COLUMNS_BLOCK_MAGIC,
        TABLE_COLUMN_AREA_END_OFFSET, TABLE_COLUMN_AREA_START_OFFSET, TABLE_COLUMN_COUNT_OFFSET,
        TABLE_COLUMN_DIRECTORY_END_OFFSET, TABLE_COLUMN_DIRECTORY_START_OFFSET, TABLE_ENTRY_LEN,
        TABLE_FIRST_ROW_OFFSET, TABLE_ID_OFFSET, TABLE_ROW_COUNT_OFFSET, USER_META_FIXED,
        USER_META_NONE, USER_META_OFFSETS16, USER_META_OFFSETS32, append_column_rank_checkpoint,
        append_row_rank_checkpoint, packed_width, put_packed, put_var_u32,
    },
};
use crate::table::{Error, Result, VALUE_VERSION_LEN, Value, blobtable::BlobRef};

// Block V1 historically sized the serialized BlobRef payload with
// `size_of::<BlobRef>()`. On 64-bit targets that produced four trailing zero
// bytes after the 20-byte wire value. Split always writes the canonical wire
// length, but accepts that legacy padding while rewriting existing SSTs.
const LEGACY_PADDED_BLOB_REF_WIRE_LEN: usize = 24;

#[derive(Clone, Copy, Debug)]
struct CellSpan {
    id: u32,
    state: CellState,
    value_start: u32,
    value_len: u32,
}

#[derive(Default)]
struct ColumnInput<'a> {
    states: Vec<CellState>,
    values: Vec<&'a [u8]>,
}

#[derive(Debug)]
struct PreparedSplitEntry<'a> {
    kind: RecordKind,
    blob: Option<BlobRef>,
    table_id: i64,
    row_v2_cells: Option<&'a [CellSpan]>,
    value: &'a [u8],
    input_value_len: usize,
    version: u64,
    user_meta_len: usize,
}

fn prepare_row_v2(bytes: &[u8], cells: &mut Vec<CellSpan>) -> bool {
    cells.clear();
    if bytes.first() != Some(&ROW_V2_VERSION) {
        return false;
    }
    let Ok(row) = RowSlice::from_bytes(bytes) else {
        return false;
    };
    if row
        .for_each_column(|id, value| {
            let (state, value_start, value_len) = if let Some(value) = value {
                (
                    CellState::Value,
                    u32::try_from(value.as_ptr() as usize - bytes.as_ptr() as usize)
                        .expect("validated RowV2 cell offset fits u32"),
                    u32::try_from(value.len()).expect("validated RowV2 cell length fits u32"),
                )
            } else {
                (CellState::Null, 0, 0)
            };
            cells.push(CellSpan {
                id,
                state,
                value_start,
                value_len,
            });
        })
        .is_err()
    {
        cells.clear();
        return false;
    }
    true
}

impl CellSpan {
    fn value<'a>(&self, row: &'a [u8]) -> Result<&'a [u8]> {
        let start = self.value_start as usize;
        let end = start
            .checked_add(self.value_len as usize)
            .ok_or(Error::InvalidFileSize)?;
        row.get(start..end).ok_or(Error::InvalidFileSize)
    }
}

#[derive(Clone, Copy, Debug)]
struct ColumnEncodingLayout {
    state_encoding: StateEncoding,
    value_encoding: ValueEncoding,
    value_count: u32,
    aux: u32,
    state_len: usize,
    ranks_len: usize,
    values_len: usize,
    inline_value_len: Option<usize>,
}

#[derive(Clone, Copy, Debug)]
struct ColumnValueLayout {
    encoding: ValueEncoding,
    aux: u32,
    values_len: usize,
}

#[derive(Clone, Copy, Debug, Default)]
struct ColumnValueSelectionStats {
    value_count: usize,
    distinct_value_count: usize,
    base_overlap: usize,
    dictionary_overlap: usize,
    periodic_suffix_len: usize,
}

const OVERLAP_SEARCH_BYTES: usize = 64;
const OVERLAP_MATCH_BYTES: usize = 32;
const OVERLAP_ANCHOR_BYTES: usize = 4;
const OVERLAP_SAMPLE_BYTES: usize = OVERLAP_SEARCH_BYTES + OVERLAP_MATCH_BYTES - 1;
const END_CHECKPOINT_STRIDE: usize = 64;

struct OverlapSample {
    bytes: Vec<u8>,
}

impl OverlapSample {
    fn new(value: &[u8]) -> Self {
        let len = value.len().min(OVERLAP_SAMPLE_BYTES);
        Self {
            bytes: value[..len].to_vec(),
        }
    }

    fn update(&mut self, value: &[u8]) {
        let len = value.len().min(OVERLAP_SAMPLE_BYTES);
        self.bytes.clear();
        self.bytes.extend_from_slice(&value[..len]);
    }

    fn as_slice(&self) -> &[u8] {
        &self.bytes
    }
}

fn bounded_overlap(left: &[u8], right: &[u8]) -> usize {
    if left.len() < OVERLAP_ANCHOR_BYTES || right.len() < OVERLAP_ANCHOR_BYTES {
        return left
            .iter()
            .zip(right)
            .take(OVERLAP_MATCH_BYTES)
            .take_while(|(left, right)| left == right)
            .count();
    }
    let anchor = &right[..OVERLAP_ANCHOR_BYTES];
    let start_count = left
        .len()
        .saturating_sub(OVERLAP_ANCHOR_BYTES - 1)
        .min(OVERLAP_SEARCH_BYTES);
    let max_match = right.len().min(OVERLAP_MATCH_BYTES);
    let mut best = 0usize;
    for start in 0..start_count {
        if &left[start..start + OVERLAP_ANCHOR_BYTES] != anchor {
            continue;
        }
        best = best.max(
            left[start..]
                .iter()
                .zip(right)
                .take(OVERLAP_MATCH_BYTES)
                .take_while(|(left, right)| left == right)
                .count(),
        );
        if best == max_match {
            break;
        }
    }
    best
}

impl ColumnValueLayout {
    fn serialized_cost(self) -> Option<usize> {
        let values_len = u32::try_from(self.values_len).ok()?;
        let mut cost = self.values_len.checked_add(var_u32_len(values_len))?;
        if self.aux != 0 {
            cost = cost.checked_add(var_u32_len(self.aux))?;
        }
        Some(cost)
    }
}

fn select_value_layout(
    base: ColumnValueLayout,
    dictionary_len: Option<usize>,
    stats: ColumnValueSelectionStats,
) -> Option<ColumnValueLayout> {
    let dictionary_len = match dictionary_len {
        Some(len) => len,
        None => return Some(base),
    };
    let dictionary = ColumnValueLayout {
        encoding: ValueEncoding::Dictionary,
        aux: 0,
        values_len: dictionary_len,
    };
    let base_cost = base.serialized_cost()?;
    let dictionary_cost = dictionary.serialized_cost()?;
    if is_complete_long_period(stats) {
        return Some(base);
    }
    let overhead = dictionary_cost.saturating_sub(base_cost);
    let overlap_gain = stats.dictionary_overlap.saturating_sub(stats.base_overlap);
    let dictionary_has_bounded_overhead = overhead <= 4096.min(base_cost / 64)
        && overlap_gain >= 1024usize.max(overhead.checked_mul(4)?);
    Some(
        if dictionary_cost < base_cost || dictionary_has_bounded_overhead {
            dictionary
        } else {
            base
        },
    )
}

fn is_complete_long_period(stats: ColumnValueSelectionStats) -> bool {
    stats.distinct_value_count >= 8
        && stats.periodic_suffix_len
            >= stats
                .distinct_value_count
                .max(16)
                .max(stats.value_count / 4)
}

fn next_periodic_suffix_len(
    periodic_suffix_len: usize,
    distance: usize,
    distinct_value_count: usize,
) -> Result<usize> {
    if distance == distinct_value_count {
        periodic_suffix_len
            .checked_add(1)
            .ok_or(Error::InvalidFileSize)
    } else {
        Ok(0)
    }
}

#[derive(Default)]
struct ColumnSizeStats {
    value_count: usize,
    null_count: usize,
    total_value_bytes: usize,
    fixed_value_width: Option<usize>,
    mixed_value_widths: bool,
    // Map values are stable slots into this vector. Slots survive the
    // Unique-to-Repeated map migration, so projection can hand one to commit.
    distinct_values: DistinctValues,
    distinct_value_ordinals: Vec<usize>,
    distinct_value_bytes: usize,
    base_overlap: usize,
    dictionary_overlap: usize,
    periodic_suffix_len: usize,
    last_value: Option<OverlapSample>,
}

enum DistinctValues {
    Unique(HashMap<Vec<u8>, usize>),
    Repeated(BTreeMap<Vec<u8>, usize>),
}

impl Default for DistinctValues {
    fn default() -> Self {
        Self::Unique(HashMap::default())
    }
}

impl DistinctValues {
    fn len(&self) -> usize {
        match self {
            Self::Unique(values) => values.len(),
            Self::Repeated(values) => values.len(),
        }
    }

    fn get_slot(&self, value: &[u8]) -> Option<usize> {
        match self {
            Self::Unique(values) => values.get(value).copied(),
            Self::Repeated(values) => values.get(value).copied(),
        }
    }

    fn is_repeated(&self) -> bool {
        matches!(self, Self::Repeated(_))
    }

    fn insert(&mut self, value: Vec<u8>, slot: usize) -> Option<usize> {
        match self {
            Self::Unique(values) => values.insert(value, slot),
            Self::Repeated(values) => values.insert(value, slot),
        }
    }

    fn dictionary_overlap_delta(&self, value: &[u8]) -> (usize, usize) {
        let Self::Repeated(values) = self else {
            return (0, 0);
        };
        dictionary_overlap_delta(values, value)
    }

    fn overlap_after_first_repeat(&self) -> usize {
        match self {
            Self::Repeated(values) => dictionary_overlap(values),
            Self::Unique(values) => {
                let mut ordered = values.keys().map(Vec::as_slice).collect::<Vec<_>>();
                ordered.sort_unstable();
                ordered
                    .windows(2)
                    .map(|pair| bounded_overlap(pair[0], pair[1]))
                    .sum()
            }
        }
    }

    fn enable_dictionary(&mut self) -> usize {
        let Self::Unique(values) = self else {
            return dictionary_overlap(self.as_repeated());
        };
        let mut ordered = BTreeMap::new();
        for (value, slot) in values.drain() {
            ordered.insert(value, slot);
        }
        let overlap = dictionary_overlap(&ordered);
        *self = Self::Repeated(ordered);
        overlap
    }

    fn as_repeated(&self) -> &BTreeMap<Vec<u8>, usize> {
        match self {
            Self::Repeated(values) => values,
            Self::Unique(_) => unreachable!(),
        }
    }
}

fn dictionary_overlap(values: &BTreeMap<Vec<u8>, usize>) -> usize {
    values
        .keys()
        .zip(values.keys().skip(1))
        .map(|(left, right)| bounded_overlap(left, right))
        .sum()
}

fn dictionary_overlap_delta(values: &BTreeMap<Vec<u8>, usize>, value: &[u8]) -> (usize, usize) {
    let predecessor = values
        .range::<[u8], _>((Unbounded, Excluded(value)))
        .next_back()
        .map(|(value, _)| value.as_slice());
    let successor = values
        .range::<[u8], _>((Included(value), Unbounded))
        .next()
        .map(|(value, _)| value.as_slice());
    let removed = predecessor
        .zip(successor)
        .map_or(0, |(left, right)| bounded_overlap(left, right));
    let added = predecessor
        .map_or(0, |left| bounded_overlap(left, value))
        .checked_add(successor.map_or(0, |right| bounded_overlap(value, right)))
        .expect("two bounded overlaps fit usize");
    (removed, added)
}

#[derive(Clone, Copy)]
struct ExistingValueSlot {
    index: usize,
    last_ordinal: usize,
}

#[derive(Clone, Copy)]
struct ProjectedColumnStats {
    value_count: usize,
    null_count: usize,
    total_value_bytes: usize,
    fixed_value_width: Option<usize>,
    mixed_value_widths: bool,
    distinct_value_count: usize,
    distinct_value_bytes: usize,
    base_overlap: usize,
    dictionary_overlap: usize,
    periodic_suffix_len: usize,
    dictionary_enabled: bool,
    existing_value_slot: Option<ExistingValueSlot>,
}

impl ColumnSizeStats {
    fn apply_projected(
        &mut self,
        cell: &CellSpan,
        row: &[u8],
        projected: ProjectedColumnStats,
    ) -> Result<()> {
        match cell.state {
            CellState::Value => {
                let value = cell.value(row)?;
                let ordinal = projected
                    .value_count
                    .checked_sub(1)
                    .ok_or(Error::InvalidFileSize)?;
                if projected.distinct_value_count == self.distinct_values.len() {
                    let existing = projected
                        .existing_value_slot
                        .ok_or(Error::InvalidFileSize)?;
                    let last_ordinal = self
                        .distinct_value_ordinals
                        .get_mut(existing.index)
                        .ok_or(Error::InvalidFileSize)?;
                    if *last_ordinal != existing.last_ordinal {
                        return Err(Error::InvalidFileSize);
                    }
                    *last_ordinal = ordinal;
                } else if projected.distinct_value_count
                    == self
                        .distinct_values
                        .len()
                        .checked_add(1)
                        .ok_or(Error::InvalidFileSize)?
                {
                    if projected.existing_value_slot.is_some()
                        || self.distinct_value_ordinals.len() != self.distinct_values.len()
                    {
                        return Err(Error::InvalidFileSize);
                    }
                    let slot = self.distinct_value_ordinals.len();
                    if self.distinct_values.insert(value.to_vec(), slot).is_some() {
                        return Err(Error::InvalidFileSize);
                    }
                    self.distinct_value_ordinals.push(ordinal);
                } else {
                    return Err(Error::InvalidFileSize);
                }
                if let Some(last_value) = &mut self.last_value {
                    last_value.update(value);
                } else {
                    self.last_value = Some(OverlapSample::new(value));
                }
            }
            CellState::Null => {}
            CellState::Absent => {}
        }
        self.value_count = projected.value_count;
        self.null_count = projected.null_count;
        self.total_value_bytes = projected.total_value_bytes;
        self.fixed_value_width = projected.fixed_value_width;
        self.mixed_value_widths = projected.mixed_value_widths;
        self.distinct_value_bytes = projected.distinct_value_bytes;
        self.base_overlap = projected.base_overlap;
        self.dictionary_overlap =
            if projected.dictionary_enabled && !self.distinct_values.is_repeated() {
                self.distinct_values.enable_dictionary()
            } else {
                projected.dictionary_overlap
            };
        if self.dictionary_overlap != projected.dictionary_overlap {
            return Err(Error::InvalidFileSize);
        }
        self.periodic_suffix_len = projected.periodic_suffix_len;
        Ok(())
    }

    fn projected(&self, cell: Option<(&CellSpan, &[u8])>) -> Result<ProjectedColumnStats> {
        let mut stats = ProjectedColumnStats {
            value_count: self.value_count,
            null_count: self.null_count,
            total_value_bytes: self.total_value_bytes,
            fixed_value_width: self.fixed_value_width,
            mixed_value_widths: self.mixed_value_widths,
            distinct_value_count: self.distinct_values.len(),
            distinct_value_bytes: self.distinct_value_bytes,
            base_overlap: self.base_overlap,
            dictionary_overlap: self.dictionary_overlap,
            periodic_suffix_len: self.periodic_suffix_len,
            dictionary_enabled: self.distinct_values.is_repeated(),
            existing_value_slot: None,
        };
        let Some((cell, row)) = cell else {
            return Ok(stats);
        };
        match cell.state {
            CellState::Value => {
                let value = cell.value(row)?;
                let ordinal = stats.value_count;
                if stats.value_count == 0 {
                    stats.fixed_value_width = Some(value.len());
                } else if stats.fixed_value_width != Some(value.len()) {
                    stats.mixed_value_widths = true;
                }
                stats.value_count = stats
                    .value_count
                    .checked_add(1)
                    .ok_or(Error::InvalidFileSize)?;
                stats.total_value_bytes = stats
                    .total_value_bytes
                    .checked_add(value.len())
                    .ok_or(Error::InvalidFileSize)?;
                if let Some(previous) = &self.last_value {
                    stats.base_overlap = stats
                        .base_overlap
                        .checked_add(bounded_overlap(previous.as_slice(), value))
                        .ok_or(Error::InvalidFileSize)?;
                }
                if let Some(slot) = self.distinct_values.get_slot(value) {
                    let last_ordinal = *self
                        .distinct_value_ordinals
                        .get(slot)
                        .ok_or(Error::InvalidFileSize)?;
                    stats.existing_value_slot = Some(ExistingValueSlot {
                        index: slot,
                        last_ordinal,
                    });
                    let distance = ordinal
                        .checked_sub(last_ordinal)
                        .ok_or(Error::InvalidFileSize)?;
                    let distinct_count = self.distinct_values.len();
                    stats.periodic_suffix_len = next_periodic_suffix_len(
                        stats.periodic_suffix_len,
                        distance,
                        distinct_count,
                    )?;
                    if !stats.dictionary_enabled {
                        stats.dictionary_overlap =
                            self.distinct_values.overlap_after_first_repeat();
                        stats.dictionary_enabled = true;
                    }
                } else {
                    stats.distinct_value_count = stats
                        .distinct_value_count
                        .checked_add(1)
                        .ok_or(Error::InvalidFileSize)?;
                    stats.distinct_value_bytes = stats
                        .distinct_value_bytes
                        .checked_add(value.len())
                        .ok_or(Error::InvalidFileSize)?;
                    if stats.dictionary_enabled {
                        let (removed, added) = self.distinct_values.dictionary_overlap_delta(value);
                        stats.dictionary_overlap = stats
                            .dictionary_overlap
                            .checked_sub(removed)
                            .and_then(|overlap| overlap.checked_add(added))
                            .ok_or(Error::InvalidFileSize)?;
                    }
                    stats.periodic_suffix_len = 0;
                }
            }
            CellState::Null => {
                stats.null_count = stats
                    .null_count
                    .checked_add(1)
                    .ok_or(Error::InvalidFileSize)?;
            }
            CellState::Absent => {}
        }
        Ok(stats)
    }
}

impl ProjectedColumnStats {
    fn encoding_layout(self, physical_row_count: usize) -> Result<ColumnEncodingLayout> {
        let state_encoding = if self.value_count == physical_row_count {
            StateEncoding::AllValue
        } else if self.null_count == physical_row_count {
            StateEncoding::AllNull
        } else {
            StateEncoding::Bitmaps
        };
        let (state_len, ranks_len) = if state_encoding == StateEncoding::Bitmaps {
            (
                physical_row_count
                    .div_ceil(8)
                    .checked_mul(2)
                    .ok_or(Error::InvalidFileSize)?,
                physical_row_count
                    .div_ceil(RANK_CHECKPOINT_STRIDE)
                    .checked_mul(COLUMN_RANK_ENTRY_LEN)
                    .ok_or(Error::InvalidFileSize)?,
            )
        } else {
            (0, 0)
        };

        let (value_layout, inline_value_len) = if self.value_count == 0 {
            (
                ColumnValueLayout {
                    encoding: ValueEncoding::NoValues,
                    aux: 0,
                    values_len: 0,
                },
                None,
            )
        } else if self.distinct_value_count == 1 {
            let len = self.distinct_value_bytes;
            if len <= 15 {
                (
                    ColumnValueLayout {
                        encoding: ValueEncoding::Constant,
                        aux: 0,
                        values_len: 0,
                    },
                    Some(len),
                )
            } else {
                (
                    ColumnValueLayout {
                        encoding: ValueEncoding::Constant,
                        aux: 0,
                        values_len: len,
                    },
                    None,
                )
            }
        } else {
            let base = if !self.mixed_value_widths {
                ColumnValueLayout {
                    encoding: ValueEncoding::FixedWidth,
                    aux: u32::try_from(self.fixed_value_width.ok_or(Error::InvalidFileSize)?)
                        .map_err(|_| Error::InvalidFileSize)?,
                    values_len: self.total_value_bytes,
                }
            } else {
                let offset_width = if self.total_value_bytes <= u16::MAX as usize {
                    2
                } else {
                    4
                };
                ColumnValueLayout {
                    encoding: if offset_width == 2 {
                        ValueEncoding::Offset16
                    } else {
                        ValueEncoding::Offset32
                    },
                    aux: 0,
                    values_len: self
                        .total_value_bytes
                        .checked_add(
                            self.value_count
                                .checked_mul(offset_width)
                                .ok_or(Error::InvalidFileSize)?,
                        )
                        .ok_or(Error::InvalidFileSize)?,
                }
            };
            let dictionary_len = if self.distinct_value_count < self.value_count
                && self.distinct_value_count <= u16::MAX as usize
            {
                let offset_width = if self.distinct_value_bytes <= u16::MAX as usize {
                    2
                } else {
                    4
                };
                let index_width = if self.distinct_value_count <= 256 {
                    1
                } else {
                    2
                };
                Some(
                    4usize
                        .checked_add(
                            self.distinct_value_count
                                .checked_mul(offset_width)
                                .ok_or(Error::InvalidFileSize)?,
                        )
                        .and_then(|size| size.checked_add(self.distinct_value_bytes))
                        .and_then(|size| {
                            size.checked_add(self.value_count.checked_mul(index_width)?)
                        })
                        .ok_or(Error::InvalidFileSize)?,
                )
            } else {
                None
            };
            (
                select_value_layout(
                    base,
                    dictionary_len,
                    ColumnValueSelectionStats {
                        value_count: self.value_count,
                        distinct_value_count: self.distinct_value_count,
                        base_overlap: self.base_overlap,
                        dictionary_overlap: self.dictionary_overlap,
                        periodic_suffix_len: self.periodic_suffix_len,
                    },
                )
                .ok_or(Error::InvalidFileSize)?,
                None,
            )
        };
        Ok(ColumnEncodingLayout {
            state_encoding,
            value_encoding: value_layout.encoding,
            value_count: u32::try_from(self.value_count).map_err(|_| Error::InvalidFileSize)?,
            aux: value_layout.aux,
            state_len,
            ranks_len,
            values_len: value_layout.values_len,
            inline_value_len,
        })
    }
}

#[derive(Debug)]
struct EncodedColumn {
    id: u32,
    state_encoding: StateEncoding,
    value_encoding: ValueEncoding,
    value_count: u32,
    aux: u32,
    state: Vec<u8>,
    ranks: Vec<u8>,
    values: Vec<u8>,
    inline_value: Option<Vec<u8>>,
}

fn encode_states(states: &[CellState]) -> Result<(StateEncoding, Vec<u8>, Vec<u8>, u32)> {
    if states.iter().all(|state| *state == CellState::Value) {
        return Ok((
            StateEncoding::AllValue,
            Vec::new(),
            Vec::new(),
            u32::try_from(states.len()).map_err(|_| Error::InvalidFileSize)?,
        ));
    }
    if states.iter().all(|state| *state == CellState::Null) {
        return Ok((StateEncoding::AllNull, Vec::new(), Vec::new(), 0));
    }
    let bitmap_bytes = states.len().div_ceil(8);
    let mut value_bits = vec![0u8; bitmap_bytes];
    let mut null_bits = vec![0u8; bitmap_bytes];
    let checkpoint_count = states.len().div_ceil(RANK_CHECKPOINT_STRIDE);
    let rank_capacity = checkpoint_count
        .checked_mul(COLUMN_RANK_ENTRY_LEN)
        .ok_or(Error::InvalidFileSize)?;
    let mut ranks = Vec::with_capacity(rank_capacity);
    let mut value_count = 0u32;
    for (row, state) in states.iter().enumerate() {
        if row % RANK_CHECKPOINT_STRIDE == 0 {
            append_column_rank_checkpoint(&mut ranks, value_count);
        }
        match state {
            CellState::Value => {
                value_bits[row / 8] |= 1 << (row % 8);
                value_count = value_count.checked_add(1).ok_or(Error::InvalidFileSize)?;
            }
            CellState::Null => null_bits[row / 8] |= 1 << (row % 8),
            CellState::Absent => {}
        }
    }
    value_bits.extend_from_slice(&null_bits);
    Ok((StateEncoding::Bitmaps, value_bits, ranks, value_count))
}

fn packed_width_max(width: usize) -> Result<u64> {
    match width {
        1..=7 => Ok((1u64 << (width * 8)) - 1),
        8 => Ok(u64::MAX),
        _ => Err(Error::InvalidFileSize),
    }
}

fn encode_byte_planes(
    output: &mut Vec<u8>,
    count: usize,
    width: usize,
    value_at: impl Fn(usize) -> Result<u64>,
) -> Result<()> {
    let stream_len = count.checked_mul(width).ok_or(Error::InvalidFileSize)?;
    let expected_end = output
        .len()
        .checked_add(stream_len)
        .ok_or(Error::InvalidFileSize)?;
    let max_value = packed_width_max(width)?;
    output.reserve(stream_len);
    for byte_index in 0..width {
        let shift = byte_index.checked_mul(8).ok_or(Error::InvalidFileSize)?;
        for index in 0..count {
            let value = value_at(index)?;
            if value > max_value {
                return Err(Error::InvalidFileSize);
            }
            output.push((value >> shift) as u8);
        }
    }
    if output.len() != expected_end {
        return Err(Error::InvalidFileSize);
    }
    Ok(())
}

fn encode_bounded_ends_byte_planes(output: &mut Vec<u8>, ends: &[u32], width: usize) -> Result<()> {
    encode_byte_planes(output, ends.len(), width, |index| {
        let end = *ends.get(index).ok_or(Error::InvalidFileSize)?;
        let previous_end = index.checked_sub(1).map_or(Ok(0), |previous| {
            ends.get(previous).copied().ok_or(Error::InvalidFileSize)
        })?;
        let ordinal = index.checked_add(1).ok_or(Error::InvalidFileSize)?;
        let encoded = if ordinal.is_multiple_of(END_CHECKPOINT_STRIDE) {
            end
        } else {
            end.checked_sub(previous_end)
                .ok_or(Error::InvalidFileSize)?
        };
        Ok(u64::from(encoded))
    })
}

fn encode_value_ends_byte_planes(
    output: &mut Vec<u8>,
    values: &[&[u8]],
    width: usize,
) -> Result<()> {
    let stream_len = values
        .len()
        .checked_mul(width)
        .ok_or(Error::InvalidFileSize)?;
    let expected_end = output
        .len()
        .checked_add(stream_len)
        .ok_or(Error::InvalidFileSize)?;
    let max_value = packed_width_max(width)?;
    let total_value_bytes = values.iter().try_fold(0u64, |end, value| {
        let value_len = u64::try_from(value.len()).map_err(|_| Error::InvalidFileSize)?;
        if value_len > max_value {
            return Err(Error::InvalidFileSize);
        }
        end.checked_add(value_len).ok_or(Error::InvalidFileSize)
    })?;
    if total_value_bytes > max_value {
        return Err(Error::InvalidFileSize);
    }
    output.reserve(stream_len);
    for byte_index in 0..width {
        let shift = byte_index.checked_mul(8).ok_or(Error::InvalidFileSize)?;
        let mut end = 0u64;
        for (index, value) in values.iter().enumerate() {
            let value_len = u64::try_from(value.len()).map_err(|_| Error::InvalidFileSize)?;
            end = end.checked_add(value_len).ok_or(Error::InvalidFileSize)?;
            let ordinal = index.checked_add(1).ok_or(Error::InvalidFileSize)?;
            let encoded = if ordinal.is_multiple_of(END_CHECKPOINT_STRIDE) {
                end
            } else {
                value_len
            };
            output.push((encoded >> shift) as u8);
        }
    }
    if output.len() != expected_end {
        return Err(Error::InvalidFileSize);
    }
    Ok(())
}

fn encode_base_values(
    values: &[&[u8]],
    layout: ColumnValueLayout,
) -> Result<(ValueEncoding, u32, Vec<u8>)> {
    if layout.encoding == ValueEncoding::FixedWidth {
        let width = usize::try_from(layout.aux).map_err(|_| Error::InvalidFileSize)?;
        let expected_len = values
            .len()
            .checked_mul(width)
            .ok_or(Error::InvalidFileSize)?;
        if width == 0
            || expected_len != layout.values_len
            || values.iter().any(|value| value.len() != width)
        {
            return Err(Error::InvalidFileSize);
        }
        let mut result = Vec::with_capacity(layout.values_len);
        for byte_index in 0..width {
            for value in values {
                result.push(value[byte_index]);
            }
        }
        return Ok((layout.encoding, layout.aux, result));
    }
    let width = match layout.encoding {
        ValueEncoding::Offset16 => 2,
        ValueEncoding::Offset32 => 4,
        _ => return Err(Error::InvalidFileSize),
    };
    let mut result = Vec::with_capacity(layout.values_len);
    encode_value_ends_byte_planes(&mut result, values, width)?;
    for value in values {
        result.extend_from_slice(value);
    }
    if result.len() != layout.values_len {
        return Err(Error::InvalidFileSize);
    }
    Ok((layout.encoding, layout.aux, result))
}

fn encode_dictionary_values(values: &[&[u8]], values_len: usize) -> Option<Vec<u8>> {
    let mut dictionary = BTreeMap::<&[u8], u16>::new();
    for value in values {
        if !dictionary.contains_key(value) {
            dictionary.insert(*value, 0);
        }
    }
    let dictionary_count = u16::try_from(dictionary.len()).ok()?;
    for (index, dictionary_index) in dictionary.values_mut().enumerate() {
        *dictionary_index = u16::try_from(index).ok()?;
    }
    let dictionary_values: Vec<&[u8]> = dictionary.keys().copied().collect();
    let dictionary_bytes = dictionary_values
        .iter()
        .try_fold(0usize, |size, value| size.checked_add(value.len()))?;
    let offset_width = if dictionary_bytes <= u16::MAX as usize {
        2
    } else {
        4
    };
    let index_width = if dictionary_values.len() <= 256 { 1 } else { 2 };
    let mut result = Vec::with_capacity(values_len);
    result.extend_from_slice(&dictionary_count.to_le_bytes());
    result.push(offset_width as u8);
    result.push(index_width as u8);
    let mut end = 0u32;
    for value in &dictionary_values {
        end = end.checked_add(u32::try_from(value.len()).ok()?)?;
        put_packed(&mut result, u64::from(end), offset_width);
    }
    for value in &dictionary_values {
        result.extend_from_slice(value);
    }
    for value in values {
        put_packed(&mut result, u64::from(*dictionary.get(value)?), index_width);
    }
    Some(result)
}

fn encode_column(
    id: u32,
    states: &[CellState],
    values: &[&[u8]],
    layout: ColumnEncodingLayout,
) -> Result<EncodedColumn> {
    let (state_encoding, state, ranks, value_count) = encode_states(states)?;
    if state_encoding != layout.state_encoding
        || state.len() != layout.state_len
        || ranks.len() != layout.ranks_len
        || value_count != layout.value_count
    {
        return Err(Error::InvalidFileSize);
    }
    if usize::try_from(value_count).map_err(|_| Error::InvalidFileSize)? != values.len()
        || (value_count == 0) != (layout.value_encoding == ValueEncoding::NoValues)
        || (layout.inline_value_len.is_some() && layout.value_encoding != ValueEncoding::Constant)
    {
        return Err(Error::InvalidFileSize);
    }
    let value_layout = ColumnValueLayout {
        encoding: layout.value_encoding,
        aux: layout.aux,
        values_len: layout.values_len,
    };
    let (value_encoding, aux, encoded) = match layout.value_encoding {
        ValueEncoding::NoValues => (ValueEncoding::NoValues, 0, Vec::new()),
        ValueEncoding::Constant => (
            ValueEncoding::Constant,
            0,
            values.first().copied().unwrap_or_default().to_vec(),
        ),
        ValueEncoding::Dictionary => (
            ValueEncoding::Dictionary,
            0,
            encode_dictionary_values(values, layout.values_len)
                .ok_or_else(|| Error::Other("dictionary encoding overflow".to_owned()))?,
        ),
        ValueEncoding::FixedWidth | ValueEncoding::Offset16 | ValueEncoding::Offset32 => {
            encode_base_values(values, value_layout)?
        }
    };
    if value_encoding != layout.value_encoding || aux != layout.aux {
        return Err(Error::InvalidFileSize);
    }
    // `Some(empty)` deliberately represents an inline empty CONST. An empty
    // Vec cannot be used as the sentinel because empty SQL byte strings are a
    // valid value and still require a serialized length of zero.
    let (values, inline_value) = match layout.inline_value_len {
        Some(expected_len) => {
            if layout.values_len != 0 || encoded.len() != expected_len {
                return Err(Error::InvalidFileSize);
            }
            (Vec::new(), Some(encoded))
        }
        None => {
            if encoded.len() != layout.values_len {
                return Err(Error::InvalidFileSize);
            }
            (encoded, None)
        }
    };
    Ok(EncodedColumn {
        id,
        state_encoding,
        value_encoding,
        value_count,
        aux,
        state,
        ranks,
        values,
        inline_value,
    })
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct TableRun {
    id: i64,
    first_row: usize,
    row_count: usize,
}

struct RunSizeModel {
    table: TableRun,
    row_v2_input_bytes: usize,
    row_v2_cell_count: usize,
    raw_value_count: usize,
    non_row_v2_raw_value_count: usize,
    columns: BTreeMap<u32, ColumnSizeStats>,
    raw_fallback: bool,
    layout_directory_size: usize,
    layout_column_area_size: usize,
    layout_raw_row_v2_size: usize,
}

#[derive(Clone, Copy, Default)]
struct RunSerializedSizes {
    directory: usize,
    column_area: usize,
    raw_row_v2: usize,
}

struct ProjectedCellStats {
    id: u32,
    stats: ProjectedColumnStats,
}

struct ProjectedRunSize {
    serialized: RunSerializedSizes,
    raw_fallback: bool,
    columnized: bool,
}

impl RunSerializedSizes {
    fn add_to(
        self,
        directory: &mut usize,
        column_area: &mut usize,
        raw_row_v2: &mut usize,
    ) -> Result<()> {
        add_size(directory, self.directory)?;
        add_size(column_area, self.column_area)?;
        add_size(raw_row_v2, self.raw_row_v2)
    }
}

impl RunSizeModel {
    fn new(id: i64, first_row: usize) -> Self {
        Self {
            table: TableRun {
                id,
                first_row,
                row_count: 0,
            },
            row_v2_input_bytes: 0,
            row_v2_cell_count: 0,
            raw_value_count: 0,
            non_row_v2_raw_value_count: 0,
            columns: BTreeMap::new(),
            raw_fallback: false,
            layout_directory_size: 0,
            layout_column_area_size: 0,
            layout_raw_row_v2_size: 0,
        }
    }

    fn serialized_sizes(&self) -> RunSerializedSizes {
        RunSerializedSizes {
            directory: self.layout_directory_size,
            column_area: self.layout_column_area_size,
            raw_row_v2: self.layout_raw_row_v2_size,
        }
    }

    fn add_row(
        &mut self,
        entry: &PreparedSplitEntry<'_>,
        projection: ProjectedRunSize,
        projected_cells: &[ProjectedCellStats],
    ) -> Result<()> {
        self.table.row_count = self
            .table
            .row_count
            .checked_add(1)
            .ok_or(Error::InvalidFileSize)?;
        let cells = entry.row_v2_cells.unwrap_or(&[]);
        if entry.kind == RecordKind::RawValue {
            self.raw_value_count = self
                .raw_value_count
                .checked_add(1)
                .ok_or(Error::InvalidFileSize)?;
            if entry.row_v2_cells.is_none() {
                self.non_row_v2_raw_value_count = self
                    .non_row_v2_raw_value_count
                    .checked_add(1)
                    .ok_or(Error::InvalidFileSize)?;
            }
        }
        if entry.row_v2_cells.is_some() {
            self.row_v2_input_bytes = self
                .row_v2_input_bytes
                .checked_add(entry.input_value_len)
                .ok_or(Error::InvalidFileSize)?;
            self.row_v2_cell_count = self
                .row_v2_cell_count
                .checked_add(cells.len())
                .ok_or(Error::InvalidFileSize)?;
        }
        if projection.raw_fallback {
            self.raw_fallback = true;
            self.columns.clear();
        } else if !self.raw_fallback {
            if cells.len() != projected_cells.len() {
                return Err(Error::InvalidFileSize);
            }
            for (cell, projected) in cells.iter().zip(projected_cells) {
                if cell.id == 0 {
                    return Err(Error::Other(
                        "Split RowV2 column id must be positive".to_owned(),
                    ));
                }
                if cell.id != projected.id {
                    return Err(Error::InvalidFileSize);
                }
                self.columns.entry(cell.id).or_default().apply_projected(
                    cell,
                    entry.value,
                    projected.stats,
                )?;
            }
        }
        self.layout_directory_size = projection.serialized.directory;
        self.layout_column_area_size = projection.serialized.column_area;
        self.layout_raw_row_v2_size = projection.serialized.raw_row_v2;
        Ok(())
    }
}

fn var_u32_len(value: u32) -> usize {
    match value {
        0..=0x7f => 1,
        0x80..=0x3fff => 2,
        0x4000..=0x1f_ffff => 3,
        0x20_0000..=0x0fff_ffff => 4,
        _ => 5,
    }
}

fn add_size(size: &mut usize, amount: usize) -> Result<()> {
    *size = size.checked_add(amount).ok_or(Error::InvalidFileSize)?;
    Ok(())
}

fn add_column_layout_size(
    directory_size: &mut usize,
    column_area_size: &mut usize,
    id_delta: u32,
    layout: ColumnEncodingLayout,
) -> Result<()> {
    add_size(directory_size, var_u32_len(id_delta))?;
    add_size(directory_size, 1)?;
    add_size(directory_size, var_u32_len(layout.value_count))?;
    if layout.aux != 0 {
        add_size(directory_size, var_u32_len(layout.aux))?;
    }
    if layout.state_encoding == StateEncoding::Bitmaps {
        let state_len = u32::try_from(layout.state_len).map_err(|_| Error::InvalidFileSize)?;
        add_size(directory_size, var_u32_len(state_len))?;
        add_size(column_area_size, layout.state_len)?;
        let ranks_len = u32::try_from(layout.ranks_len).map_err(|_| Error::InvalidFileSize)?;
        add_size(directory_size, var_u32_len(ranks_len))?;
        add_size(column_area_size, layout.ranks_len)?;
    }
    if let Some(inline_value_len) = layout.inline_value_len {
        let len = u32::try_from(inline_value_len).map_err(|_| Error::InvalidFileSize)?;
        add_size(directory_size, var_u32_len(len))?;
        add_size(directory_size, inline_value_len)?;
    } else if layout.value_count != 0 {
        let values_len = u32::try_from(layout.values_len).map_err(|_| Error::InvalidFileSize)?;
        add_size(directory_size, var_u32_len(values_len))?;
        add_size(column_area_size, layout.values_len)?;
    }
    Ok(())
}

struct RunSizeProjection<'a, 'value> {
    run: Option<&'a RunSizeModel>,
    entry: Option<&'a PreparedSplitEntry<'value>>,
}

struct RunProjectionContext {
    physical_row_count: usize,
    row_v2_input_bytes: usize,
    has_columns: bool,
    resource_fallback: bool,
}

impl RunSizeProjection<'_, '_> {
    fn project(&self, projected_cells: &mut Vec<ProjectedCellStats>) -> Result<ProjectedRunSize> {
        projected_cells.clear();
        let mut sizes = RunSerializedSizes::default();
        let context = self.context()?;
        if context.resource_fallback || !context.has_columns {
            sizes.raw_row_v2 = context.row_v2_input_bytes;
            return Ok(ProjectedRunSize {
                serialized: sizes,
                raw_fallback: context.resource_fallback,
                columnized: false,
            });
        }
        projected_cells.reserve(self.pending_cells().len());
        self.add_layout_size(
            context.physical_row_count,
            &mut sizes.directory,
            &mut sizes.column_area,
            projected_cells,
        )?;
        Ok(ProjectedRunSize {
            serialized: sizes,
            raw_fallback: false,
            columnized: true,
        })
    }

    fn context(&self) -> Result<RunProjectionContext> {
        let physical_row_count = self
            .run
            .map_or(0, |run| run.table.row_count)
            .checked_add(usize::from(self.entry.is_some()))
            .ok_or(Error::InvalidFileSize)?;
        let pending = self
            .entry
            .filter(|entry| entry.row_v2_cells.is_some())
            .map_or(0, |entry| entry.input_value_len);
        let row_v2_input_bytes = self
            .run
            .map_or(0, |run| run.row_v2_input_bytes)
            .checked_add(pending)
            .ok_or(Error::InvalidFileSize)?;
        if self.run.is_some_and(|run| run.raw_fallback) {
            return Ok(RunProjectionContext {
                physical_row_count,
                row_v2_input_bytes,
                has_columns: false,
                resource_fallback: true,
            });
        }
        let pending = self
            .entry
            .and_then(|entry| entry.row_v2_cells)
            .map_or(0, <[CellSpan]>::len);
        let row_v2_cell_count = self
            .run
            .map_or(0, |run| run.row_v2_cell_count)
            .checked_add(pending)
            .ok_or(Error::InvalidFileSize)?;
        let existing_column_count = self.run.map_or(0, |run| run.columns.len());
        let pending_column_count = self.pending_cells().len();
        let column_count_upper_bound = existing_column_count
            .checked_add(pending_column_count)
            .ok_or(Error::InvalidFileSize)?;
        let matrix_upper_bound = physical_row_count.checked_mul(column_count_upper_bound);
        let column_count = if column_count_upper_bound <= u16::MAX as usize
            && matrix_upper_bound.is_some_and(|matrix| matrix <= MAX_COLUMN_STATE_CELLS)
        {
            column_count_upper_bound
        } else {
            self.merged_column_count()?
        };
        let matrix_size = physical_row_count
            .checked_mul(column_count)
            .ok_or(Error::InvalidFileSize)?;
        let resource_fallback = physical_row_count > u16::MAX as usize
            || column_count > u16::MAX as usize
            || row_v2_input_bytes > MAX_COLUMNIZED_INPUT_BYTES
            || row_v2_cell_count > MAX_COLUMN_STATE_CELLS
            || matrix_size > MAX_COLUMN_STATE_CELLS;
        Ok(RunProjectionContext {
            physical_row_count,
            row_v2_input_bytes,
            has_columns: column_count != 0,
            resource_fallback,
        })
    }

    fn pending_cells(&self) -> &[CellSpan] {
        self.entry
            .and_then(|entry| entry.row_v2_cells)
            .unwrap_or(&[])
    }

    fn merged_column_count(&self) -> Result<usize> {
        let empty_columns = BTreeMap::new();
        let columns = self.run.map_or(&empty_columns, |run| &run.columns);
        let mut existing = columns.keys().copied().peekable();
        let mut pending = self.pending_cells().iter().map(|cell| cell.id).peekable();
        let mut count = 0usize;
        while existing.peek().is_some() || pending.peek().is_some() {
            match (existing.peek().copied(), pending.peek().copied()) {
                (Some(existing_id), Some(pending_id)) if existing_id == pending_id => {
                    existing.next();
                    pending.next();
                }
                (Some(existing_id), Some(pending_id)) if existing_id < pending_id => {
                    existing.next();
                }
                (Some(_), Some(_)) => {
                    pending.next();
                }
                (Some(_), None) => {
                    existing.next();
                }
                (None, Some(_)) => {
                    pending.next();
                }
                (None, None) => unreachable!(),
            }
            count = count.checked_add(1).ok_or(Error::InvalidFileSize)?;
        }
        Ok(count)
    }

    fn add_layout_size(
        &self,
        rows: usize,
        directory_size: &mut usize,
        column_area_size: &mut usize,
        projected_cells: &mut Vec<ProjectedCellStats>,
    ) -> Result<()> {
        let empty_columns = BTreeMap::new();
        let columns = self.run.map_or(&empty_columns, |run| &run.columns);
        let empty_stats = ColumnSizeStats::default();
        let mut existing = columns.iter().peekable();
        let mut pending = self.pending_cells().iter().peekable();
        let mut previous_id = 0u32;
        while existing.peek().is_some() || pending.peek().is_some() {
            let existing_id = existing.peek().map(|(id, _)| **id);
            let pending_id = pending.peek().map(|cell| cell.id);
            let id = match (existing_id, pending_id) {
                (Some(existing), Some(pending)) => existing.min(pending),
                (Some(existing), None) => existing,
                (None, Some(pending)) => pending,
                (None, None) => unreachable!(),
            };
            let stats = if existing_id == Some(id) {
                existing.next().expect("peeked").1
            } else {
                &empty_stats
            };
            let cell = if pending_id == Some(id) {
                Some(pending.next().expect("peeked"))
            } else {
                None
            };
            let projected = stats.projected(cell.map(|cell| {
                (
                    cell,
                    self.entry.expect("pending cell belongs to an entry").value,
                )
            }))?;
            let layout = projected.encoding_layout(rows)?;
            if cell.is_some() {
                projected_cells.push(ProjectedCellStats {
                    id,
                    stats: projected,
                });
            }
            let id_delta = id.checked_sub(previous_id).ok_or(Error::InvalidFileSize)?;
            if id == 0 || id_delta == 0 {
                return Err(Error::InvalidFileSize);
            }
            add_column_layout_size(directory_size, column_area_size, id_delta, layout)?;
            previous_id = id;
        }
        Ok(())
    }
}

struct ProspectiveBodySize {
    body: usize,
    active_run: ProjectedRunSize,
}

struct EncodedRun {
    table: TableRun,
    columns: Vec<EncodedColumn>,
}

#[derive(Clone, Copy)]
struct TableDirectoryEntry {
    table: TableRun,
    column_count: usize,
    directory_start: usize,
    directory_end: usize,
    area_start: usize,
    area_end: usize,
}

#[derive(Default)]
pub(super) struct SplitColumnsBlockBuilder {
    keys: EntrySlice,
    user_metas: EntrySlice,
    values: EntrySlice,
    versions: Vec<u64>,
    old_versions: Vec<u64>,
    kinds: Vec<RecordKind>,
    blobs: Vec<Option<BlobRef>>,
    row_v2: Vec<bool>,
    row_v2_scratch: Vec<CellSpan>,
    projected_cells_scratch: Vec<ProjectedCellStats>,
    size_runs: Vec<RunSizeModel>,
    total_key_size: usize,
    total_user_meta_size: usize,
    first_user_meta_len: usize,
    user_meta_lengths_equal: bool,
    min_version: u64,
    max_version: u64,
    raw_value_size: usize,
    blob_count: usize,
    old_version_count: usize,
    closed_run_directory_size: usize,
    closed_run_column_area_size: usize,
    closed_run_raw_row_v2_size: usize,
    estimated_body_size: usize,
    common_prefix_len: usize,
    error: Option<Error>,
}

impl SplitColumnsBlockBuilder {
    fn row_count(&self) -> usize {
        self.keys.length()
    }

    fn prepare_entry<'a>(
        key: &[u8],
        value: &'a Value,
        blob_ref: Option<BlobRef>,
        row_v2_scratch: &'a mut Vec<CellSpan>,
    ) -> Result<PreparedSplitEntry<'a>> {
        if value.user_meta().len() > u8::MAX as usize {
            return Err(Error::Other("user metadata exceeds u8".to_owned()));
        }
        let (kind, blob) = Self::classify(*value, blob_ref)?;
        let is_row_v2 = kind == RecordKind::RawValue
            && value.get_value().len() <= MAX_COLUMNIZED_INPUT_BYTES
            && prepare_row_v2(value.get_value(), row_v2_scratch);
        let table_id = check_record_key(key)
            .and_then(|()| decode_table_id(key))
            .unwrap_or(i64::MIN);
        Ok(PreparedSplitEntry {
            kind,
            blob,
            table_id,
            row_v2_cells: is_row_v2.then_some(row_v2_scratch.as_slice()),
            value: value.get_value(),
            input_value_len: value.get_value().len(),
            version: value.version,
            user_meta_len: value.user_meta().len(),
        })
    }

    fn try_add_entry(
        &mut self,
        key: &[u8],
        value: Value,
        blob_ref: Option<BlobRef>,
        target_block_size: usize,
        allow_rotate: bool,
    ) -> Result<BlockAdmission> {
        let mut row_v2_scratch = std::mem::take(&mut self.row_v2_scratch);
        let mut projected_cells_scratch = std::mem::take(&mut self.projected_cells_scratch);
        let result = (|| {
            let entry = Self::prepare_entry(key, &value, blob_ref, &mut row_v2_scratch)?;
            let prospective = self.body_size(Some((key, &entry)), &mut projected_cells_scratch)?;
            if allow_rotate && !self.is_empty() && prospective.body > target_block_size {
                return Ok(BlockAdmission::Rotate);
            }
            self.add_prepared_entry(key, &value, entry, prospective, &projected_cells_scratch)?;
            Ok(BlockAdmission::Added)
        })();
        row_v2_scratch.clear();
        self.row_v2_scratch = row_v2_scratch;
        projected_cells_scratch.clear();
        self.projected_cells_scratch = projected_cells_scratch;
        result
    }

    fn add_prepared_entry(
        &mut self,
        key: &[u8],
        value: &Value,
        entry: PreparedSplitEntry<'_>,
        prospective: ProspectiveBodySize,
        projected_cells: &[ProjectedCellStats],
    ) -> Result<()> {
        if entry.version != value.version
            || entry.user_meta_len != value.user_meta().len()
            || entry.input_value_len != value.get_value().len()
        {
            return Err(Error::Other(
                "Split entry does not match its prepared state".to_owned(),
            ));
        }
        self.record_size_model(key, &entry, prospective.active_run, projected_cells)?;
        self.keys.append(key);
        self.user_metas.append(value.user_meta());
        self.values.append(if entry.kind == RecordKind::RawValue {
            value.get_value()
        } else {
            &[]
        });
        self.versions.push(value.version);
        self.old_versions.push(0);
        self.kinds.push(entry.kind);
        self.blobs.push(entry.blob);
        self.row_v2.push(entry.row_v2_cells.is_some());
        self.common_prefix_len = key_diff_idx(self.first_key(), self.last_key());
        self.estimated_body_size = prospective.body;
        Ok(())
    }

    fn classify(value: Value, blob_ref: Option<BlobRef>) -> Result<(RecordKind, Option<BlobRef>)> {
        if value.meta & !KNOWN_META_BITS != 0 {
            return Err(Error::Other(
                "Split value has unknown metadata bits".to_owned(),
            ));
        }
        if value.is_deleted() {
            if blob_ref.is_some() || value.is_blob_ref() || !value.get_value().is_empty() {
                return Err(Error::Other("tombstone carries a payload".to_owned()));
            }
            return Ok((RecordKind::Tombstone, None));
        }
        if let Some(blob_ref) = blob_ref {
            return Ok((RecordKind::BlobRef, Some(blob_ref)));
        }
        if value.is_blob_ref() {
            let payload = value.get_value();
            let canonical = match payload.len() {
                BLOB_REF_WIRE_LEN => payload,
                LEGACY_PADDED_BLOB_REF_WIRE_LEN
                    if payload[BLOB_REF_WIRE_LEN..]
                        .iter()
                        .all(|padding| *padding == 0) =>
                {
                    &payload[..BLOB_REF_WIRE_LEN]
                }
                _ => {
                    return Err(Error::Other(
                        "BlobRef payload has invalid length or padding".to_owned(),
                    ));
                }
            };
            return Ok((RecordKind::BlobRef, Some(BlobRef::deserialize(canonical))));
        }
        Ok((RecordKind::RawValue, None))
    }

    fn body_size(
        &self,
        pending: Option<(&[u8], &PreparedSplitEntry<'_>)>,
        projected_cells: &mut Vec<ProjectedCellStats>,
    ) -> Result<ProspectiveBodySize> {
        projected_cells.clear();
        let current_rows = self.row_count();
        let row_count = current_rows
            .checked_add(usize::from(pending.is_some()))
            .ok_or(Error::InvalidFileSize)?;
        if row_count == 0 {
            return Ok(ProspectiveBodySize {
                body: 0,
                active_run: ProjectedRunSize {
                    serialized: RunSerializedSizes::default(),
                    raw_fallback: false,
                    columnized: false,
                },
            });
        }
        u32::try_from(row_count).map_err(|_| Error::InvalidFileSize)?;

        let total_key_size = self
            .total_key_size
            .checked_add(pending.map_or(0, |(key, _)| key.len()))
            .ok_or(Error::InvalidFileSize)?;
        let common_prefix_len = match pending {
            Some((key, _)) if current_rows == 0 => key.len(),
            Some((key, _)) => key_diff_idx(self.first_key(), key),
            None => self.common_prefix_len,
        };
        u16::try_from(common_prefix_len).map_err(|_| Error::InvalidFileSize)?;
        let key_suffix_size = total_key_size
            .checked_sub(
                row_count
                    .checked_mul(common_prefix_len)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)?;
        let key_suffix_size_u32 =
            u32::try_from(key_suffix_size).map_err(|_| Error::InvalidFileSize)?;
        let key_end_width = packed_width(u64::from(key_suffix_size_u32), &[2, 4]);

        let (min_version, max_version) = match pending {
            Some((_, entry)) if current_rows == 0 => (entry.version, entry.version),
            Some((_, entry)) => (
                self.min_version.min(entry.version),
                self.max_version.max(entry.version),
            ),
            None => (self.min_version, self.max_version),
        };
        let version_width = packed_width(max_version - min_version, &[1, 2, 4, 8]);
        let total_user_meta_size = self
            .total_user_meta_size
            .checked_add(pending.map_or(0, |(_, entry)| entry.user_meta_len))
            .ok_or(Error::InvalidFileSize)?;
        let first_user_meta_len = if current_rows == 0 {
            pending
                .map(|(_, entry)| entry.user_meta_len)
                .ok_or(Error::InvalidFileSize)?
        } else {
            self.first_user_meta_len
        };
        let user_meta_lengths_equal = if current_rows == 0 {
            true
        } else {
            self.user_meta_lengths_equal
                && pending.is_none_or(|(_, entry)| entry.user_meta_len == first_user_meta_len)
        };
        let user_meta_mode = if total_user_meta_size == 0 {
            USER_META_NONE
        } else if first_user_meta_len != 0 && user_meta_lengths_equal {
            USER_META_FIXED
        } else if total_user_meta_size <= u16::MAX as usize {
            USER_META_OFFSETS16
        } else {
            USER_META_OFFSETS32
        };
        let user_meta_offsets_size = match user_meta_mode {
            USER_META_NONE | USER_META_FIXED => 0,
            USER_META_OFFSETS16 => row_count.checked_mul(2).ok_or(Error::InvalidFileSize)?,
            USER_META_OFFSETS32 => row_count.checked_mul(4).ok_or(Error::InvalidFileSize)?,
            _ => unreachable!(),
        };
        let user_meta_arena_size = total_user_meta_size
            .checked_add(user_meta_offsets_size)
            .ok_or(Error::InvalidFileSize)?;

        let mut column_directory_size = 0usize;
        let mut column_area_size = 0usize;
        let mut raw_row_v2_size = 0usize;
        let pending_in_last_run = pending.is_some_and(|(_, entry)| {
            self.size_runs
                .last()
                .is_some_and(|run| run.table.id == entry.table_id)
        });
        add_size(&mut column_directory_size, self.closed_run_directory_size)?;
        add_size(&mut column_area_size, self.closed_run_column_area_size)?;
        add_size(&mut raw_row_v2_size, self.closed_run_raw_row_v2_size)?;
        let mut active_run = ProjectedRunSize {
            serialized: RunSerializedSizes::default(),
            raw_fallback: false,
            columnized: false,
        };
        if let Some(run) = self.size_runs.last() {
            let entry = pending_in_last_run.then(|| pending.expect("pending entry").1);
            active_run = if let Some(entry) = entry {
                RunSizeProjection {
                    run: Some(run),
                    entry: Some(entry),
                }
                .project(projected_cells)?
            } else {
                ProjectedRunSize {
                    serialized: run.serialized_sizes(),
                    raw_fallback: run.raw_fallback,
                    columnized: !run.raw_fallback && !run.columns.is_empty(),
                }
            };
            active_run.serialized.add_to(
                &mut column_directory_size,
                &mut column_area_size,
                &mut raw_row_v2_size,
            )?;
        }
        let mut table_count = self.size_runs.len();
        if pending.is_some() && !pending_in_last_run {
            active_run = RunSizeProjection {
                run: None,
                entry: pending.map(|(_, entry)| entry),
            }
            .project(projected_cells)?;
            active_run.serialized.add_to(
                &mut column_directory_size,
                &mut column_area_size,
                &mut raw_row_v2_size,
            )?;
            table_count = table_count.checked_add(1).ok_or(Error::InvalidFileSize)?;
        }
        u32::try_from(table_count).map_err(|_| Error::InvalidFileSize)?;

        let pending_raw_value_size = pending.map_or(0, |(_, entry)| {
            usize::from(entry.kind == RecordKind::RawValue && entry.row_v2_cells.is_none())
                * entry.input_value_len
        });
        let raw_value_size = self
            .raw_value_size
            .checked_add(pending_raw_value_size)
            .and_then(|size| size.checked_add(raw_row_v2_size))
            .ok_or(Error::InvalidFileSize)?;
        let mut raw_value_count = 0usize;
        for (index, run) in self.size_runs.iter().enumerate() {
            let columnized = if index + 1 == self.size_runs.len() && pending_in_last_run {
                active_run.columnized
            } else {
                !run.raw_fallback && !run.columns.is_empty()
            };
            raw_value_count = raw_value_count
                .checked_add(if columnized {
                    run.non_row_v2_raw_value_count
                } else {
                    run.raw_value_count
                })
                .ok_or(Error::InvalidFileSize)?;
        }
        if let Some((_, entry)) = pending {
            let pending_is_raw = entry.kind == RecordKind::RawValue
                && (!active_run.columnized || entry.row_v2_cells.is_none());
            raw_value_count = raw_value_count
                .checked_add(usize::from(pending_is_raw))
                .ok_or(Error::InvalidFileSize)?;
        }
        let raw_value_size_u32 =
            u32::try_from(raw_value_size).map_err(|_| Error::InvalidFileSize)?;
        let raw_value_offset_width = packed_width(u64::from(raw_value_size_u32), &[2, 4]);
        let raw_value_offsets_size = raw_value_count
            .checked_mul(raw_value_offset_width)
            .ok_or(Error::InvalidFileSize)?;
        let blob_count = self
            .blob_count
            .checked_add(pending.map_or(0, |(_, entry)| {
                usize::from(entry.kind == RecordKind::BlobRef)
            }))
            .ok_or(Error::InvalidFileSize)?;
        let blob_arena_size = blob_count
            .checked_mul(BLOB_REF_WIRE_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let old_arena_size = self
            .old_version_count
            .checked_mul(VALUE_VERSION_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let rank_checkpoint_size = row_count
            .div_ceil(RANK_CHECKPOINT_STRIDE)
            .checked_mul(ROW_RANK_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;

        let mut body_size = HEADER_LEN;
        for section_size in [
            common_prefix_len,
            row_count
                .checked_mul(key_end_width)
                .ok_or(Error::InvalidFileSize)?,
            row_count
                .checked_mul(version_width)
                .ok_or(Error::InvalidFileSize)?,
            raw_value_offsets_size,
            row_count,
            rank_checkpoint_size,
            table_count
                .checked_mul(TABLE_ENTRY_LEN)
                .ok_or(Error::InvalidFileSize)?,
            column_directory_size,
            column_area_size,
            key_suffix_size,
            old_arena_size,
            user_meta_arena_size,
            raw_value_size,
            blob_arena_size,
        ] {
            add_size(&mut body_size, section_size)?;
        }
        u32::try_from(body_size).map_err(|_| Error::InvalidFileSize)?;
        Ok(ProspectiveBodySize {
            body: body_size,
            active_run,
        })
    }

    fn record_size_model(
        &mut self,
        key: &[u8],
        entry: &PreparedSplitEntry<'_>,
        active_run: ProjectedRunSize,
        projected_cells: &[ProjectedCellStats],
    ) -> Result<()> {
        let row = self.row_count();
        if self
            .size_runs
            .last()
            .is_none_or(|run| run.table.id != entry.table_id)
        {
            if let Some(run) = self.size_runs.last() {
                let serialized_sizes = run.serialized_sizes();
                self.closed_run_directory_size = self
                    .closed_run_directory_size
                    .checked_add(serialized_sizes.directory)
                    .ok_or(Error::InvalidFileSize)?;
                self.closed_run_column_area_size = self
                    .closed_run_column_area_size
                    .checked_add(serialized_sizes.column_area)
                    .ok_or(Error::InvalidFileSize)?;
                self.closed_run_raw_row_v2_size = self
                    .closed_run_raw_row_v2_size
                    .checked_add(serialized_sizes.raw_row_v2)
                    .ok_or(Error::InvalidFileSize)?;
            }
            self.size_runs.push(RunSizeModel::new(entry.table_id, row));
        }
        self.size_runs
            .last_mut()
            .expect("run inserted above")
            .add_row(entry, active_run, projected_cells)?;
        self.total_key_size = self
            .total_key_size
            .checked_add(key.len())
            .ok_or(Error::InvalidFileSize)?;
        self.total_user_meta_size = self
            .total_user_meta_size
            .checked_add(entry.user_meta_len)
            .ok_or(Error::InvalidFileSize)?;
        if row == 0 {
            self.first_user_meta_len = entry.user_meta_len;
            self.user_meta_lengths_equal = true;
            self.min_version = entry.version;
            self.max_version = entry.version;
        } else {
            self.user_meta_lengths_equal &= entry.user_meta_len == self.first_user_meta_len;
            self.min_version = self.min_version.min(entry.version);
            self.max_version = self.max_version.max(entry.version);
        }
        if entry.kind == RecordKind::RawValue && entry.row_v2_cells.is_none() {
            self.raw_value_size = self
                .raw_value_size
                .checked_add(entry.input_value_len)
                .ok_or(Error::InvalidFileSize)?;
        }
        if entry.kind == RecordKind::BlobRef {
            self.blob_count = self
                .blob_count
                .checked_add(1)
                .ok_or(Error::InvalidFileSize)?;
        }
        Ok(())
    }

    fn encode_runs(&self) -> Result<Vec<EncodedRun>> {
        let mut encoded_runs = Vec::with_capacity(self.size_runs.len());
        for size_run in &self.size_runs {
            let table = size_run.table;
            if size_run.raw_fallback || size_run.columns.is_empty() {
                encoded_runs.push(EncodedRun {
                    table,
                    columns: Vec::new(),
                });
                continue;
            }
            let layouts = size_run
                .columns
                .iter()
                .map(|(&id, stats)| {
                    Ok((id, stats.projected(None)?.encoding_layout(table.row_count)?))
                })
                .collect::<Result<BTreeMap<_, _>>>()?;
            let mut inputs = layouts
                .iter()
                .map(|(&id, layout)| {
                    (
                        id,
                        ColumnInput {
                            states: vec![CellState::Absent; table.row_count],
                            values: Vec::with_capacity(layout.value_count as usize),
                        },
                    )
                })
                .collect::<BTreeMap<_, _>>();
            for local_row in 0..table.row_count {
                let row = table
                    .first_row
                    .checked_add(local_row)
                    .ok_or(Error::InvalidFileSize)?;
                if self.kinds.get(row) != Some(&RecordKind::RawValue)
                    || !self.row_v2.get(row).copied().unwrap_or(false)
                {
                    continue;
                }
                let value = self.values.get_entry(row);
                let row_v2 = RowSlice::from_bytes(value).map_err(|_| Error::InvalidFileSize)?;
                let mut visitor_error = None;
                row_v2
                    .for_each_column(|id, value| {
                        if visitor_error.is_some() {
                            return;
                        }
                        let Some(column) = inputs.get_mut(&id) else {
                            visitor_error = Some(Error::InvalidFileSize);
                            return;
                        };
                        let Some(state) = column.states.get_mut(local_row) else {
                            visitor_error = Some(Error::InvalidFileSize);
                            return;
                        };
                        if *state != CellState::Absent {
                            visitor_error = Some(Error::InvalidFileSize);
                            return;
                        }
                        match value {
                            Some(value) => {
                                *state = CellState::Value;
                                column.values.push(value);
                            }
                            None => *state = CellState::Null,
                        }
                    })
                    .map_err(|_| Error::InvalidFileSize)?;
                if let Some(error) = visitor_error {
                    return Err(error);
                }
            }
            let mut columns = Vec::with_capacity(inputs.len());
            for (id, input) in inputs {
                let layout = *layouts.get(&id).ok_or(Error::InvalidFileSize)?;
                columns.push(encode_column(id, &input.states, &input.values, layout)?);
            }
            // Split is a format choice, not a per-run size probe. Once
            // selected, every admitted RowV2 run is transposed so the outer
            // LZ4/Zstd codec can observe adjacent values from the same column.
            encoded_runs.push(EncodedRun { table, columns });
        }
        Ok(encoded_runs)
    }

    fn finish_body_into(&self, body: &mut Vec<u8>) -> Result<()> {
        let row_count = self.row_count();
        if row_count == 0 {
            return Err(Error::Other(
                "cannot finish an empty Split block".to_owned(),
            ));
        }
        let runs = self.encode_runs()?;
        let mut row_kinds = self.kinds.clone();
        for run in &runs {
            if !run.columns.is_empty() {
                let row_end = run
                    .table
                    .first_row
                    .checked_add(run.table.row_count)
                    .ok_or(Error::InvalidFileSize)?;
                for row in run.table.first_row..row_end {
                    if row_kinds[row] == RecordKind::RawValue && self.row_v2[row] {
                        row_kinds[row] = RecordKind::RowV2Columns;
                    }
                }
            }
        }

        let mut raw_values = Vec::new();
        let mut blob_refs = Vec::new();
        for (row, kind) in row_kinds.iter().copied().enumerate() {
            match kind {
                RecordKind::RawValue => raw_values.extend_from_slice(self.values.get_entry(row)),
                RecordKind::BlobRef => {
                    let blob = self.blobs[row]
                        .ok_or_else(|| Error::Other("missing BlobRef".to_owned()))?;
                    let mut bytes = [0u8; BLOB_REF_WIRE_LEN];
                    blob.serialize(&mut bytes);
                    blob_refs.extend_from_slice(&bytes);
                }
                RecordKind::RowV2Columns | RecordKind::Tombstone => {}
            }
        }

        let mut column_directory = Vec::new();
        let mut column_area = Vec::new();
        let mut table_entries = Vec::with_capacity(runs.len());
        for run in &runs {
            let directory_start = column_directory.len();
            let area_start = column_area.len();
            encode_column_run(&run.columns, &mut column_directory, &mut column_area)?;
            table_entries.push(TableDirectoryEntry {
                table: run.table,
                column_count: run.columns.len(),
                directory_start,
                directory_end: column_directory.len(),
                area_start,
                area_end: column_area.len(),
            });
        }

        let common_prefix = &self.keys.get_entry(0)[..self.common_prefix_len];
        let mut key_suffixes = Vec::new();
        let mut key_ends_u32 = Vec::with_capacity(row_count);
        let mut key_end = 0usize;
        for row in 0..row_count {
            let suffix = &self.keys.get_entry(row)[self.common_prefix_len..];
            key_end = key_end
                .checked_add(suffix.len())
                .ok_or(Error::InvalidFileSize)?;
            key_ends_u32.push(u32::try_from(key_end).map_err(|_| Error::InvalidFileSize)?);
            key_suffixes.extend_from_slice(suffix);
        }
        let key_end_width = packed_width(key_end as u64, &[2, 4]);
        let min_version = self.versions.iter().copied().min().unwrap_or(0);
        let max_delta = self
            .versions
            .iter()
            .copied()
            .map(|version| version - min_version)
            .max()
            .unwrap_or(0);
        let version_width = packed_width(max_delta, &[1, 2, 4, 8]);
        let raw_value_count = row_kinds
            .iter()
            .filter(|kind| **kind == RecordKind::RawValue)
            .count();
        let raw_values_len = u32::try_from(raw_values.len()).map_err(|_| Error::InvalidFileSize)?;
        let raw_value_offset_width = packed_width(u64::from(raw_values_len), &[2, 4]);
        let first_user_meta_len = self.user_metas.get_entry(0).len();
        let user_meta_mode = if self.total_user_meta_size == 0 {
            USER_META_NONE
        } else if first_user_meta_len != 0
            && (0..row_count).all(|row| self.user_metas.get_entry(row).len() == first_user_meta_len)
        {
            USER_META_FIXED
        } else if self.total_user_meta_size <= u16::MAX as usize {
            USER_META_OFFSETS16
        } else {
            USER_META_OFFSETS32
        };
        let user_meta_offset_width = if user_meta_mode == USER_META_OFFSETS16 {
            2
        } else {
            4
        };

        let mut key_ends = Vec::with_capacity(
            row_count
                .checked_mul(key_end_width)
                .ok_or(Error::InvalidFileSize)?,
        );
        let mut version_deltas = Vec::with_capacity(
            row_count
                .checked_mul(version_width)
                .ok_or(Error::InvalidFileSize)?,
        );
        let mut raw_value_offsets = Vec::with_capacity(
            raw_value_count
                .checked_mul(raw_value_offset_width)
                .ok_or(Error::InvalidFileSize)?,
        );
        let mut tags = Vec::with_capacity(row_count);
        let mut old_arena = Vec::new();
        let mut user_offsets = Vec::new();
        let mut user_values = Vec::new();
        let mut rank_entries = Vec::new();
        let mut ranks = RowRanks::default();
        for row in 0..row_count {
            if row % RANK_CHECKPOINT_STRIDE == 0 {
                ranks.encode(&mut rank_entries)?;
            }
            let kind = row_kinds[row];
            let mut tag = kind as u8;
            if self.old_versions[row] != 0 {
                tag |= ROW_TAG_HAS_OLD_VERSION;
                old_arena.extend_from_slice(&self.old_versions[row].to_le_bytes());
            }
            let user_meta = self.user_metas.get_entry(row);
            tags.push(tag);
            ranks.add(kind, self.old_versions[row] != 0)?;
            match user_meta_mode {
                USER_META_NONE => {}
                USER_META_FIXED => user_values.extend_from_slice(user_meta),
                USER_META_OFFSETS16 | USER_META_OFFSETS32 => {
                    user_values.extend_from_slice(user_meta);
                    put_packed(
                        &mut user_offsets,
                        u64::try_from(user_values.len()).map_err(|_| Error::InvalidFileSize)?,
                        user_meta_offset_width,
                    );
                }
                _ => unreachable!(),
            }
        }
        encode_bounded_ends_byte_planes(&mut key_ends, &key_ends_u32, key_end_width)?;
        encode_byte_planes(&mut version_deltas, row_count, version_width, |row| {
            self.versions
                .get(row)
                .copied()
                .ok_or(Error::InvalidFileSize)?
                .checked_sub(min_version)
                .ok_or(Error::InvalidFileSize)
        })?;
        let raw_value_slices = row_kinds
            .iter()
            .copied()
            .enumerate()
            .filter(|(_, kind)| *kind == RecordKind::RawValue)
            .map(|(row, _)| self.values.get_entry(row))
            .collect::<Vec<_>>();
        encode_value_ends_byte_planes(
            &mut raw_value_offsets,
            &raw_value_slices,
            raw_value_offset_width,
        )?;
        let mut user_arena = user_offsets;
        user_arena.extend_from_slice(&user_values);

        let row_area_offset = HEADER_LEN + common_prefix.len();
        let table_offset = checked_sum(&[
            row_area_offset,
            key_ends.len(),
            version_deltas.len(),
            tags.len(),
            raw_value_offsets.len(),
            rank_entries.len(),
        ])?;
        let column_offset = table_offset
            .checked_add(
                table_entries
                    .len()
                    .checked_mul(TABLE_ENTRY_LEN)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)?;
        let column_area_offset = column_offset
            .checked_add(column_directory.len())
            .ok_or(Error::InvalidFileSize)?;
        let key_offset = column_area_offset
            .checked_add(column_area.len())
            .ok_or(Error::InvalidFileSize)?;
        let old_offset = key_offset
            .checked_add(key_suffixes.len())
            .ok_or(Error::InvalidFileSize)?;
        let user_offset = old_offset
            .checked_add(old_arena.len())
            .ok_or(Error::InvalidFileSize)?;
        let raw_offset = user_offset
            .checked_add(user_arena.len())
            .ok_or(Error::InvalidFileSize)?;
        let blob_offset = raw_offset
            .checked_add(raw_values.len())
            .ok_or(Error::InvalidFileSize)?;
        let body_len = blob_offset
            .checked_add(blob_refs.len())
            .ok_or(Error::InvalidFileSize)?;
        for value in [
            row_area_offset,
            table_offset,
            column_offset,
            column_area_offset,
            key_offset,
            old_offset,
            user_offset,
            raw_offset,
            blob_offset,
            body_len,
        ] {
            u32::try_from(value).map_err(|_| Error::InvalidFileSize)?;
        }

        let body_start = body.len();
        body.resize(
            body_start
                .checked_add(HEADER_LEN)
                .ok_or(Error::InvalidFileSize)?,
            0,
        );
        let header = &mut body[body_start..body_start + HEADER_LEN];
        header[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()]
            .copy_from_slice(SPLIT_COLUMNS_BLOCK_MAGIC);
        let flags = if runs.iter().any(|run| !run.columns.is_empty()) {
            HAS_COLUMNS_FLAG
        } else {
            0
        } | if blob_refs.is_empty() {
            0
        } else {
            HAS_BLOB_REFS_FLAG
        } | if old_arena.is_empty() {
            0
        } else {
            HAS_OLD_VERSIONS_FLAG
        } | if user_meta_mode == USER_META_NONE {
            0
        } else {
            HAS_USER_METAS_FLAG
        };
        LittleEndian::write_u16(&mut header[HEADER_FLAGS_OFFSET..], flags);
        LittleEndian::write_u32(
            &mut header[HEADER_ROW_COUNT_OFFSET..],
            u32::try_from(row_count).map_err(|_| Error::InvalidFileSize)?,
        );
        LittleEndian::write_u32(
            &mut header[HEADER_TABLE_COUNT_OFFSET..],
            u32::try_from(table_entries.len()).map_err(|_| Error::InvalidFileSize)?,
        );
        LittleEndian::write_u32(
            &mut header[HEADER_COMMON_PREFIX_LEN_OFFSET..],
            u32::try_from(common_prefix.len()).map_err(|_| Error::InvalidFileSize)?,
        );
        header[HEADER_KEY_END_WIDTH_OFFSET] = key_end_width as u8;
        header[HEADER_VERSION_WIDTH_OFFSET] = version_width as u8;
        header[HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET] = raw_value_offset_width as u8;
        header[HEADER_USER_META_MODE_OFFSET] = user_meta_mode;
        LittleEndian::write_u64(&mut header[HEADER_VERSION_BASE_OFFSET..], min_version);
        for (offset, value) in [
            (HEADER_ROW_AREA_OFFSET, row_area_offset),
            (HEADER_TABLE_DIRECTORY_OFFSET, table_offset),
            (HEADER_COLUMN_DIRECTORY_OFFSET, column_offset),
            (HEADER_COLUMN_AREA_OFFSET, column_area_offset),
            (HEADER_KEY_SUFFIXES_OFFSET, key_offset),
            (HEADER_OLD_VERSIONS_OFFSET, old_offset),
            (HEADER_USER_METAS_OFFSET, user_offset),
            (HEADER_RAW_VALUES_OFFSET, raw_offset),
            (HEADER_BLOB_REFS_OFFSET, blob_offset),
            (HEADER_BODY_LEN_OFFSET, body_len),
        ] {
            LittleEndian::write_u32(&mut header[offset..], value as u32);
        }
        body.extend_from_slice(common_prefix);
        body.extend_from_slice(&key_ends);
        body.extend_from_slice(&version_deltas);
        body.extend_from_slice(&tags);
        body.extend_from_slice(&raw_value_offsets);
        body.extend_from_slice(&rank_entries);
        for table in &table_entries {
            let mut entry = [0u8; TABLE_ENTRY_LEN];
            LittleEndian::write_i64(&mut entry[TABLE_ID_OFFSET..], table.table.id);
            LittleEndian::write_u32(
                &mut entry[TABLE_FIRST_ROW_OFFSET..],
                table.table.first_row as u32,
            );
            LittleEndian::write_u32(
                &mut entry[TABLE_ROW_COUNT_OFFSET..],
                table.table.row_count as u32,
            );
            LittleEndian::write_u16(
                &mut entry[TABLE_COLUMN_COUNT_OFFSET..],
                u16::try_from(table.column_count).map_err(|_| Error::InvalidFileSize)?,
            );
            LittleEndian::write_u32(
                &mut entry[TABLE_COLUMN_DIRECTORY_START_OFFSET..],
                table.directory_start as u32,
            );
            LittleEndian::write_u32(
                &mut entry[TABLE_COLUMN_DIRECTORY_END_OFFSET..],
                table.directory_end as u32,
            );
            LittleEndian::write_u32(
                &mut entry[TABLE_COLUMN_AREA_START_OFFSET..],
                table.area_start as u32,
            );
            LittleEndian::write_u32(
                &mut entry[TABLE_COLUMN_AREA_END_OFFSET..],
                table.area_end as u32,
            );
            body.extend_from_slice(&entry);
        }
        body.extend_from_slice(&column_directory);
        body.extend_from_slice(&column_area);
        body.extend_from_slice(&key_suffixes);
        body.extend_from_slice(&old_arena);
        body.extend_from_slice(&user_arena);
        body.extend_from_slice(&raw_values);
        body.extend_from_slice(&blob_refs);
        if body.len() - body_start != body_len {
            return Err(Error::InvalidFileSize);
        }
        Ok(())
    }
}

fn checked_sum(values: &[usize]) -> Result<usize> {
    values.iter().try_fold(0usize, |sum, value| {
        sum.checked_add(*value).ok_or(Error::InvalidFileSize)
    })
}

#[derive(Default)]
struct RowRanks {
    raw_rows: usize,
    blob_rows: usize,
    old_versions: usize,
}

impl RowRanks {
    fn add(&mut self, kind: RecordKind, has_old_version: bool) -> Result<()> {
        match kind {
            RecordKind::RawValue => {
                self.raw_rows = self.raw_rows.checked_add(1).ok_or(Error::InvalidFileSize)?;
            }
            RecordKind::RowV2Columns => {}
            RecordKind::BlobRef => {
                self.blob_rows = self
                    .blob_rows
                    .checked_add(1)
                    .ok_or(Error::InvalidFileSize)?;
            }
            RecordKind::Tombstone => {}
        }
        self.old_versions = self
            .old_versions
            .checked_add(usize::from(has_old_version))
            .ok_or(Error::InvalidFileSize)?;
        Ok(())
    }

    fn encode(&self, output: &mut Vec<u8>) -> Result<()> {
        let ranks = [
            u32::try_from(self.raw_rows).map_err(|_| Error::InvalidFileSize)?,
            u32::try_from(self.blob_rows).map_err(|_| Error::InvalidFileSize)?,
            u32::try_from(self.old_versions).map_err(|_| Error::InvalidFileSize)?,
        ];
        append_row_rank_checkpoint(output, ranks);
        Ok(())
    }
}

fn encode_column_run(
    columns: &[EncodedColumn],
    directory: &mut Vec<u8>,
    area: &mut Vec<u8>,
) -> Result<()> {
    if columns.is_empty() {
        return Ok(());
    }
    let mut previous_id = 0u32;
    for column in columns {
        if column.id == 0 || column.id <= previous_id {
            return Err(Error::InvalidFileSize);
        }
        let id_delta = column.id - previous_id;
        put_var_u32(directory, id_delta);
        previous_id = column.id;
        let mut tag =
            column.state_encoding as u8 | ((column.value_encoding as u8) << COLUMN_VALUE_SHIFT);
        if column.inline_value.is_some() {
            tag |= COLUMN_INLINE_VALUE;
        }
        if column.aux != 0 {
            tag |= COLUMN_HAS_AUX;
        }
        directory.push(tag);
        put_var_u32(directory, column.value_count);
        if column.aux != 0 {
            put_var_u32(directory, column.aux);
        }
        if column.state_encoding == StateEncoding::Bitmaps {
            area.extend_from_slice(&column.state);
            put_var_u32(
                directory,
                u32::try_from(column.state.len()).map_err(|_| Error::InvalidFileSize)?,
            );
            area.extend_from_slice(&column.ranks);
            put_var_u32(
                directory,
                u32::try_from(column.ranks.len()).map_err(|_| Error::InvalidFileSize)?,
            );
        }
        if let Some(inline_value) = &column.inline_value {
            put_var_u32(
                directory,
                u32::try_from(inline_value.len()).map_err(|_| Error::InvalidFileSize)?,
            );
            directory.extend_from_slice(inline_value);
        } else if column.value_count != 0 {
            area.extend_from_slice(&column.values);
            put_var_u32(
                directory,
                u32::try_from(column.values.len()).map_err(|_| Error::InvalidFileSize)?,
            );
        }
    }
    Ok(())
}

impl BlockBuilder for SplitColumnsBlockBuilder {
    const FORMAT: BlockFormat = BlockFormat::SplitColumnsBlock;

    fn new() -> Self {
        Self::default()
    }

    fn is_empty(&self) -> bool {
        self.row_count() == 0
    }

    fn first_key(&self) -> &[u8] {
        self.keys.get_entry(0)
    }

    fn last_key(&self) -> &[u8] {
        self.keys.get_last()
    }

    fn last_key_order(&self, key: &[u8]) -> Option<Ordering> {
        (!self.is_empty()).then(|| self.last_key().cmp(key))
    }

    fn add_entry(&mut self, key: &[u8], value: Value, blob_ref: Option<BlobRef>) {
        if self.error.is_some() {
            return;
        }
        if let Err(error) = self.try_add_entry(key, value, blob_ref, usize::MAX, false) {
            self.error = Some(error);
        }
    }

    fn patch_last_old_version(&mut self, version: u64) {
        if let Some(last) = self.old_versions.last_mut() {
            if *last == 0 {
                *last = version;
                self.old_version_count += 1;
                self.estimated_body_size += VALUE_VERSION_LEN;
            }
        }
    }

    fn uncompressed_size(&self) -> usize {
        self.estimated_body_size
    }

    fn estimated_size(&self) -> usize {
        self.estimated_body_size
    }

    fn finish_into(&self, output: &mut Vec<u8>) -> Result<()> {
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        let body_start = output.len();
        self.finish_body_into(output)?;
        let body_len = output.len() - body_start;
        if body_len != self.estimated_body_size {
            return Err(Error::Other(format!(
                "Split body size changed during finalization: predicted {}, encoded {}",
                self.estimated_body_size, body_len
            )));
        }
        Ok(())
    }

    fn reset(&mut self) {
        self.keys.reset();
        self.user_metas.reset();
        self.values.reset();
        self.versions.clear();
        self.old_versions.clear();
        self.kinds.clear();
        self.blobs.clear();
        self.row_v2.clear();
        self.row_v2_scratch.clear();
        self.projected_cells_scratch.clear();
        self.size_runs.clear();
        self.total_key_size = 0;
        self.total_user_meta_size = 0;
        self.first_user_meta_len = 0;
        self.user_meta_lengths_equal = false;
        self.min_version = 0;
        self.max_version = 0;
        self.raw_value_size = 0;
        self.blob_count = 0;
        self.old_version_count = 0;
        self.closed_run_directory_size = 0;
        self.closed_run_column_area_size = 0;
        self.closed_run_raw_row_v2_size = 0;
        self.estimated_body_size = 0;
        self.common_prefix_len = 0;
        self.error = None;
    }
}

impl BuilderImpl<SplitColumnsBlockBuilder> {
    /// Adds one entry while using Split's exact prospective body size for the
    /// soft block target. All SST bookkeeping and hard-limit checks remain in
    /// the common builder.
    pub(super) fn add_split_columns(
        &mut self,
        inner_key: crate::table::InnerKey<'_>,
        value: &Value,
        blob_ref: Option<BlobRef>,
    ) -> Result<()> {
        self.add_with_admission(
            inner_key,
            value,
            blob_ref,
            |builder, key, value, blob_ref, target, allow_rotate| {
                builder.try_add_entry(key, value, blob_ref, target, allow_rotate)
            },
        )
    }
}

#[cfg(test)]
#[path = "tests/split_columns_block_builder.rs"]
mod tests;
