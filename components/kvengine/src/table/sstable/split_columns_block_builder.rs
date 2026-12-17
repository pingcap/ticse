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
    builder::{
        BlockAdmission, BlockBuilder, BuilderImpl, EntrySlice, encode_block_body, key_diff_idx,
    },
    split_columns_block_codec::{
        BLOB_REF_WIRE_LEN, BlockMode, COLUMN_HAS_AUX, COLUMN_INLINE_VALUE, COLUMN_RANK_ENTRY_LEN,
        COLUMN_VALUE_SHIFT, DICTIONARY_HEADER_LEN, DICTIONARY_LAYOUT_FLAG, HAS_BLOB_REFS_FLAG,
        HAS_COLUMNS_FLAG, HAS_OLD_VERSIONS_FLAG, HAS_ROW_SUMMARIES_FLAG, HAS_USER_METAS_FLAG,
        HEADER_BLOB_REFS_OFFSET, HEADER_BLOCK_MODE_OFFSET, HEADER_BODY_LEN_OFFSET,
        HEADER_COMMON_PREFIX_LEN_OFFSET, HEADER_FLAGS_OFFSET, HEADER_KEY_END_WIDTH_OFFSET,
        HEADER_KEY_SUFFIXES_OFFSET, HEADER_LEN, HEADER_MAGIC_OFFSET, HEADER_MODE_PARAMETER_OFFSET,
        HEADER_MODE_SECTION_1_OFFSET, HEADER_MODE_SECTION_2_OFFSET, HEADER_OLD_VERSIONS_OFFSET,
        HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET, HEADER_RAW_VALUES_OFFSET, HEADER_ROW_AREA_OFFSET,
        HEADER_ROW_COUNT_OFFSET, HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET,
        HEADER_ROW_VALUE_LEN_WIDTH_OFFSET, HEADER_USER_META_MODE_OFFSET, HEADER_USER_METAS_OFFSET,
        HEADER_VERSION_BASE_OFFSET, HEADER_VERSION_WIDTH_OFFSET, KEY_SUFFIX_FIXED, KNOWN_META_BITS,
        MAX_COLUMN_STATE_CELLS, MAX_COLUMNIZED_INPUT_BYTES, RANK_CHECKPOINT_STRIDE,
        ROW_RANK_ENTRY_LEN, ROW_TAG_HAS_OLD_VERSION, RecordKind, RowV2CellState as CellState,
        RowV2ColumnStateEncoding as StateEncoding, RowV2ColumnValueEncoding as ValueEncoding,
        SPLIT_COLUMNS_BLOCK_MAGIC, USER_META_FIXED, USER_META_NONE, USER_META_OFFSETS16,
        USER_META_OFFSETS32, append_column_rank_checkpoint, append_row_rank_checkpoint,
        dictionary_id_bits, dictionary_ids_len, packed_width, put_packed, put_var_u32,
    },
};
use crate::table::{Error, NO_COMPRESSION, Result, VALUE_VERSION_LEN, Value, blobtable::BlobRef};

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

struct ColumnInput<'a> {
    dictionary: Option<&'a BTreeMap<Vec<u8>, usize>>,
    id: u32,
    layout: ColumnEncodingLayout,
    states: Vec<CellState>,
    values: Vec<&'a [u8]>,
}

#[derive(Debug)]
struct PreparedSplitEntry<'a> {
    kind: RecordKind,
    blob: Option<BlobRef>,
    table_id: Option<i64>,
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
// Minimum size improvement for admission estimates and encoded finalists.
const MIN_TRANSFORM_SAVINGS_BYTES: usize = 32;
// Preserve a useful columnized block when the next table would make it Raw.
const TABLE_BOUNDARY_CUT_TARGET_DIVISOR: usize = 4;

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

// Column candidates have passed BlockSizeProjection::context: at most u16::MAX
// rows and MAX_COLUMNIZED_INPUT_BYTES of validated RowV2 input. Value
// statistics and their per-row metadata remain bounded by those limits during
// encoding.
impl ColumnValueLayout {
    fn serialized_cost(self) -> Option<usize> {
        let values_len = u32::try_from(self.values_len).ok()?;
        let mut cost = self.values_len;
        if self.encoding != ValueEncoding::FixedWidth {
            cost += var_u32_len(values_len);
        }
        if self.aux != 0 {
            cost += var_u32_len(self.aux);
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
    let dictionary_has_bounded_overhead =
        overhead <= 4096.min(base_cost / 64) && overlap_gain >= 1024usize.max(overhead * 4);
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
) -> usize {
    if distance == distinct_value_count {
        periodic_suffix_len + 1
    } else {
        0
    }
}

#[derive(Default)]
struct ColumnSizeStats {
    payload_sizes: ColumnSerializedSizes,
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
    let added = predecessor.map_or(0, |left| bounded_overlap(left, value))
        + successor.map_or(0, |right| bounded_overlap(value, right));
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
        if cell.state == CellState::Null {
            self.null_count += 1;
            return if self.null_count == projected.null_count {
                Ok(())
            } else {
                Err(Error::InvalidFileSize)
            };
        }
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
                } else if projected.distinct_value_count == self.distinct_values.len() + 1 {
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
            CellState::Null => unreachable!("handled above"),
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
                stats.value_count += 1;
                stats.total_value_bytes += value.len();
                if let Some(previous) = &self.last_value {
                    stats.base_overlap += bounded_overlap(previous.as_slice(), value);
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
                    );
                    if !stats.dictionary_enabled {
                        stats.dictionary_overlap =
                            self.distinct_values.overlap_after_first_repeat();
                        stats.dictionary_enabled = true;
                    }
                } else {
                    stats.distinct_value_count += 1;
                    stats.distinct_value_bytes += value.len();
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
                stats.null_count += 1;
            }
            CellState::Absent => {}
        }
        Ok(stats)
    }
}

impl ProjectedColumnStats {
    fn encoding_layout(self, physical_row_count: usize) -> Result<ColumnEncodingLayout> {
        let state_encoding =
            StateEncoding::from_counts(physical_row_count, self.value_count, self.null_count);
        let state_len = physical_row_count.div_ceil(8) * state_encoding.bitmap_count();
        let ranks_len = if state_encoding.has_ranks() {
            column_rank_bytes(physical_row_count)
        } else {
            0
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
                    values_len: self.total_value_bytes + self.value_count * offset_width,
                }
            };
            let dictionary_len = if self.distinct_value_count < self.value_count
                && self.distinct_value_count <= u16::MAX as usize
            {
                Some(
                    dictionary_encoded_len(
                        self.value_count,
                        self.distinct_value_count,
                        self.distinct_value_bytes,
                        dictionary_offset_width(
                            self.distinct_value_bytes,
                            !self.mixed_value_widths,
                        ),
                    )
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

fn encode_states(states: &[CellState], encoding: StateEncoding) -> Result<(Vec<u8>, Vec<u8>, u32)> {
    let rows = u16::try_from(states.len()).map_err(|_| Error::InvalidFileSize)?;
    if encoding.bitmap_count() == 0 {
        let all_values = encoding == StateEncoding::AllValue;
        let expected = if all_values {
            CellState::Value
        } else {
            CellState::Null
        };
        if !states.iter().all(|&state| state == expected) {
            return Err(Error::InvalidFileSize);
        }
        return Ok((
            Vec::new(),
            Vec::new(),
            if all_values { u32::from(rows) } else { 0 },
        ));
    }

    let bitmap_bytes = states.len().div_ceil(8);
    let mut bits = vec![0u8; bitmap_bytes * encoding.bitmap_count()];
    let rank_bytes = if encoding.has_ranks() {
        column_rank_bytes(states.len())
    } else {
        0
    };
    let mut ranks = Vec::with_capacity(rank_bytes);
    let mut values = 0u16;
    let mut nulls = 0usize;
    for (row, state) in states.iter().enumerate() {
        if encoding.has_ranks() && row != 0 && row % RANK_CHECKPOINT_STRIDE == 0 {
            append_column_rank_checkpoint(&mut ranks, values);
        }
        let bit = 1 << (row % 8);
        match state {
            CellState::Value => {
                bits[row / 8] |= bit;
                values += 1;
            }
            CellState::Null => {
                nulls += 1;
                match encoding {
                    StateEncoding::Bitmaps => bits[bitmap_bytes + row / 8] |= bit,
                    StateEncoding::NullOrAbsent => bits[row / 8] |= bit,
                    _ => {}
                }
            }
            CellState::Absent => {}
        }
    }
    // A zero bit has a different meaning in each single-bitmap encoding.
    // A mismatched projection must not silently turn NULL into missing.
    if StateEncoding::from_counts(states.len(), usize::from(values), nulls) != encoding {
        return Err(Error::InvalidFileSize);
    }
    Ok((bits, ranks, u32::from(values)))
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
        let shift = byte_index * 8;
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

/// Fixed suffixes omit the end stream; variable suffixes retain checkpoints.
fn encode_key_ends_byte_planes(output: &mut Vec<u8>, ends: &[u32], width: usize) -> Result<()> {
    match width {
        KEY_SUFFIX_FIXED => {
            let suffix_len = *ends.first().ok_or(Error::InvalidFileSize)? as usize;
            for (row, &end) in ends.iter().enumerate() {
                if (row + 1).checked_mul(suffix_len) != Some(end as usize) {
                    return Err(Error::InvalidFileSize);
                }
            }
            Ok(())
        }
        2 | 4 => encode_bounded_ends_byte_planes(output, ends, width),
        _ => Err(Error::InvalidFileSize),
    }
}

fn encode_bounded_ends_byte_planes(output: &mut Vec<u8>, ends: &[u32], width: usize) -> Result<()> {
    encode_byte_planes(output, ends.len(), width, |index| {
        let end = *ends.get(index).ok_or(Error::InvalidFileSize)?;
        let previous_end = index.checked_sub(1).map_or(Ok(0), |previous| {
            ends.get(previous).copied().ok_or(Error::InvalidFileSize)
        })?;
        let ordinal = index + 1;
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
        let shift = byte_index * 8;
        let mut end = 0u64;
        for (index, value) in values.iter().enumerate() {
            let value_len = u64::try_from(value.len()).map_err(|_| Error::InvalidFileSize)?;
            end += value_len;
            let ordinal = index + 1;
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

/// Stores one cumulative payload end per value, with equal byte positions
/// grouped together. Adjacent entries locate a cell without summing earlier
/// lengths.
fn encode_cumulative_value_ends_byte_planes(
    output: &mut Vec<u8>,
    values: &[&[u8]],
    width: usize,
) -> Result<()> {
    let max_value = packed_width_max(width)?;
    let stream_len = values.len() * width;
    let start = output.len();
    let output_end = start + stream_len;
    output.resize(output_end, 0);
    let mut end = 0u64;
    for (index, value) in values.iter().enumerate() {
        end += value.len() as u64;
        if end > max_value {
            return Err(Error::InvalidFileSize);
        }
        for plane in 0..width {
            output[start + plane * values.len() + index] = (end >> (plane * 8)) as u8;
        }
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
    encode_cumulative_value_ends_byte_planes(&mut result, values, width)?;
    for value in values {
        result.extend_from_slice(value);
    }
    if result.len() != layout.values_len {
        return Err(Error::InvalidFileSize);
    }
    Ok((layout.encoding, layout.aux, result))
}

fn dictionary_offset_width(dictionary_bytes: usize, fixed_width: bool) -> usize {
    if fixed_width {
        0
    } else if dictionary_bytes <= u16::MAX as usize {
        2
    } else {
        4
    }
}

fn dictionary_encoded_len(
    value_count: usize,
    dictionary_count: usize,
    dictionary_bytes: usize,
    offset_width: usize,
) -> Option<usize> {
    Some(
        DICTIONARY_HEADER_LEN
            + dictionary_ids_len(value_count, dictionary_count)?
            + dictionary_count * offset_width
            + dictionary_bytes,
    )
}

fn encode_dictionary_values(
    values: &[&[u8]],
    values_len: usize,
    dictionary: &BTreeMap<Vec<u8>, usize>,
) -> Option<Vec<u8>> {
    if dictionary.len() > values.len() {
        return None;
    }
    let dictionary_count = u16::try_from(dictionary.len()).ok()?;
    let id_bits = dictionary_id_bits(dictionary.len())?;
    // Even the largest dictionary uses IDs 0..u16::MAX, leaving a sentinel.
    let mut ids = vec![u16::MAX; dictionary.len()];
    let first_width = values.first()?.len();
    let mut fixed_width = true;
    let mut dictionary_bytes = 0usize;
    for (index, (value, &slot)) in dictionary.iter().enumerate() {
        dictionary_bytes += value.len();
        fixed_width &= value.len() == first_width;
        let id = ids.get_mut(slot)?;
        if *id != u16::MAX {
            return None;
        }
        *id = index as u16;
    }
    let offset_width = dictionary_offset_width(dictionary_bytes, fixed_width);
    if dictionary_encoded_len(
        values.len(),
        dictionary.len(),
        dictionary_bytes,
        offset_width,
    )? != values_len
    {
        return None;
    }
    let mut result = Vec::with_capacity(values_len);
    result.extend_from_slice(&dictionary_count.to_le_bytes());
    result.push(DICTIONARY_LAYOUT_FLAG | offset_width as u8);
    // A 16-bit ID plus at most seven pending bits fits in this accumulator.
    let mut packed = 0u32;
    let mut pending_bits = 0usize;
    for value in values {
        let slot = *dictionary.get(*value)?;
        packed |= u32::from(*ids.get(slot)?) << pending_bits;
        pending_bits += id_bits;
        while pending_bits >= 8 {
            result.push(packed as u8);
            packed >>= 8;
            pending_bits -= 8;
        }
    }
    if pending_bits != 0 {
        result.push(packed as u8);
    }
    if offset_width != 0 {
        let mut end = 0usize;
        for value in dictionary.keys() {
            end += value.len();
            put_packed(&mut result, end as u64, offset_width);
        }
    }
    for value in dictionary.keys() {
        result.extend_from_slice(value);
    }
    Some(result)
}

fn encode_column(
    dictionary: Option<&BTreeMap<Vec<u8>, usize>>,
    id: u32,
    states: &[CellState],
    values: &[&[u8]],
    layout: ColumnEncodingLayout,
) -> Result<EncodedColumn> {
    let state_encoding = layout.state_encoding;
    let (state, ranks, value_count) = encode_states(states, state_encoding)?;
    if state.len() != layout.state_len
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
        ValueEncoding::Dictionary => {
            let dictionary = dictionary.ok_or(Error::InvalidFileSize)?;
            let payload = encode_dictionary_values(values, layout.values_len, dictionary);
            (
                ValueEncoding::Dictionary,
                0,
                payload.ok_or(Error::InvalidFileSize)?,
            )
        }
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

#[derive(Clone, Copy, Default)]
struct ColumnStateCounts {
    // The first occurrence of either state increments its counter permanently.
    with_values: usize,
    with_nulls: usize,
    // Only columns in the incoming row can still cover every physical row.
    always_present: usize,
    all_values: usize,
}

struct BlockSizeModel {
    table_id: Option<i64>,
    row_count: usize,
    row_v2_input_bytes: usize,
    row_v2_cell_count: usize,
    max_row_value_len: usize,
    max_row_present_count: usize,
    raw_value_count: usize,
    non_row_v2_raw_value_count: usize,
    columns: BTreeMap<u32, ColumnSizeStats>,
    // Cache a count varint for every column. A missing field can change its
    // state encoding without changing the cached payload.
    column_payload_sizes: ColumnSerializedSizes,
    states: ColumnStateCounts,
    // Mixed/unknown table keys or column resource caps permanently select Raw
    // for this block; reset starts a new model.
    raw_only: bool,
    sparse_record_size: usize,
}

#[derive(Clone, Copy, Default)]
struct ColumnSerializedSizes {
    directory: usize,
    column_area: usize,
}

impl ColumnSerializedSizes {
    fn add(&mut self, other: Self) -> Result<()> {
        add_size(&mut self.directory, other.directory)?;
        add_size(&mut self.column_area, other.column_area)
    }

    fn replace(&mut self, old: Self, new: Self) -> Result<()> {
        self.directory = self
            .directory
            .checked_sub(old.directory)
            .and_then(|size| size.checked_add(new.directory))
            .ok_or(Error::InvalidFileSize)?;
        self.column_area = self
            .column_area
            .checked_sub(old.column_area)
            .and_then(|size| size.checked_add(new.column_area))
            .ok_or(Error::InvalidFileSize)?;
        Ok(())
    }
}

struct ProjectedCellStats {
    id: u32,
    stats: ProjectedColumnStats,
    payload_sizes: ColumnSerializedSizes,
}

struct ProjectedBlockSize {
    serialized: ColumnSerializedSizes,
    payload: ColumnSerializedSizes,
    states: ColumnStateCounts,
    raw_only: bool,
    columnized: bool,
}

impl BlockSizeModel {
    fn new(table_id: Option<i64>) -> Self {
        Self {
            table_id,
            row_count: 0,
            row_v2_input_bytes: 0,
            row_v2_cell_count: 0,
            max_row_value_len: 0,
            max_row_present_count: 0,
            raw_value_count: 0,
            non_row_v2_raw_value_count: 0,
            columns: BTreeMap::new(),
            column_payload_sizes: ColumnSerializedSizes::default(),
            states: ColumnStateCounts::default(),
            raw_only: false,
            sparse_record_size: 0,
        }
    }

    fn add_row(
        &mut self,
        entry: &PreparedSplitEntry<'_>,
        projection: ProjectedBlockSize,
        projected_cells: &[ProjectedCellStats],
        sparse_record_size: usize,
    ) -> Result<()> {
        self.row_count = self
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
            self.max_row_value_len = self.max_row_value_len.max(entry.input_value_len);
            self.max_row_present_count = self.max_row_present_count.max(cells.len());
            self.row_v2_input_bytes = self
                .row_v2_input_bytes
                .checked_add(entry.input_value_len)
                .ok_or(Error::InvalidFileSize)?;
            self.row_v2_cell_count = self
                .row_v2_cell_count
                .checked_add(cells.len())
                .ok_or(Error::InvalidFileSize)?;
            self.sparse_record_size = self
                .sparse_record_size
                .checked_add(sparse_record_size)
                .ok_or(Error::InvalidFileSize)?;
        }
        if projection.raw_only {
            self.raw_only = true;
            self.columns.clear();
            self.column_payload_sizes = ColumnSerializedSizes::default();
            self.states = ColumnStateCounts::default();
        } else if !self.raw_only {
            if cells.len() != projected_cells.len() {
                return Err(Error::InvalidFileSize);
            }
            let checked_id = |cell: &CellSpan, projected: &ProjectedCellStats| -> Result<u32> {
                if cell.id == 0 {
                    return Err(Error::Other(
                        "Split RowV2 column id must be positive".to_owned(),
                    ));
                }
                if cell.id != projected.id {
                    return Err(Error::InvalidFileSize);
                }
                Ok(cell.id)
            };
            // Rows that contain exactly the same sorted IDs as the existing
            // columns can update them in order instead of searching the tree
            // once per cell. Rows with missing or new IDs keep the entry path.
            let aligned = self.columns.len() == cells.len()
                && self
                    .columns
                    .keys()
                    .copied()
                    .eq(cells.iter().map(|cell| cell.id));
            if aligned {
                for (column, (cell, projected)) in self
                    .columns
                    .values_mut()
                    .zip(cells.iter().zip(projected_cells))
                {
                    checked_id(cell, projected)?;
                    column.apply_projected(cell, entry.value, projected.stats)?;
                    column.payload_sizes = projected.payload_sizes;
                }
            } else {
                for (cell, projected) in cells.iter().zip(projected_cells) {
                    let id = checked_id(cell, projected)?;
                    let column = self.columns.entry(id).or_default();
                    column.apply_projected(cell, entry.value, projected.stats)?;
                    column.payload_sizes = projected.payload_sizes;
                }
            }
            self.column_payload_sizes = projection.payload;
            self.states = projection.states;
        }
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

fn var_u64_len(value: u64) -> usize {
    let bits = 64 - value.leading_zeros() as usize;
    bits.max(1).div_ceil(7)
}

fn put_var_u64(output: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        output.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

fn sparse_record_len(cells: &[CellSpan]) -> Result<usize> {
    let count = u32::try_from(cells.len()).map_err(|_| Error::InvalidFileSize)?;
    let mut len = var_u32_len(count);
    let mut previous_id = 0u32;
    for cell in cells {
        let delta = cell
            .id
            .checked_sub(previous_id)
            .ok_or(Error::InvalidFileSize)?;
        if delta == 0 {
            return Err(Error::InvalidFileSize);
        }
        let tag = (u64::from(delta) << 1) | u64::from(cell.state == CellState::Null);
        add_size(&mut len, var_u64_len(tag))?;
        if cell.state == CellState::Value {
            add_size(&mut len, var_u32_len(cell.value_len))?;
            add_size(&mut len, cell.value_len as usize)?;
        }
        previous_id = cell.id;
    }
    Ok(len)
}

fn append_sparse_record(output: &mut Vec<u8>, value: &[u8], cells: &[CellSpan]) -> Result<()> {
    put_var_u32(
        output,
        u32::try_from(cells.len()).map_err(|_| Error::InvalidFileSize)?,
    );
    let mut previous_id = 0u32;
    for cell in cells {
        let delta = cell
            .id
            .checked_sub(previous_id)
            .ok_or(Error::InvalidFileSize)?;
        if delta == 0 {
            return Err(Error::InvalidFileSize);
        }
        let tag = (u64::from(delta) << 1) | u64::from(cell.state == CellState::Null);
        put_var_u64(output, tag);
        if cell.state == CellState::Value {
            put_var_u32(output, cell.value_len);
            output.extend_from_slice(cell.value(value)?);
        }
        previous_id = cell.id;
    }
    Ok(())
}

fn add_size(size: &mut usize, amount: usize) -> Result<()> {
    *size = size.checked_add(amount).ok_or(Error::InvalidFileSize)?;
    Ok(())
}

fn column_layout_sizes(layout: ColumnEncodingLayout) -> Result<ColumnSerializedSizes> {
    let mut sizes = ColumnSerializedSizes {
        directory: 1 + if layout.state_encoding.has_ranks() {
            var_u32_len(layout.value_count)
        } else {
            0
        },
        column_area: 0,
    };
    if layout.aux != 0 {
        add_size(&mut sizes.directory, var_u32_len(layout.aux))?;
    }
    if let Some(inline_value_len) = layout.inline_value_len {
        let len = u32::try_from(inline_value_len).map_err(|_| Error::InvalidFileSize)?;
        add_size(&mut sizes.directory, var_u32_len(len))?;
        add_size(&mut sizes.directory, inline_value_len)?;
    } else if layout.value_count != 0 {
        let values_len = u32::try_from(layout.values_len).map_err(|_| Error::InvalidFileSize)?;
        if layout.value_encoding != ValueEncoding::FixedWidth {
            add_size(&mut sizes.directory, var_u32_len(values_len))?;
        }
        add_size(&mut sizes.column_area, layout.values_len)?;
    }
    Ok(sizes)
}

fn column_rank_bytes(row_count: usize) -> usize {
    row_count.div_ceil(RANK_CHECKPOINT_STRIDE).saturating_sub(1) * COLUMN_RANK_ENTRY_LEN
}

/// Sizes all state streams in the block. Only columns with a value bitmap
/// carry rank checkpoints. Directory counts are included in the payload sizes.
fn bitmap_state_sizes(
    row_count: usize,
    bitmap_count: usize,
    ranked_columns: usize,
) -> Result<ColumnSerializedSizes> {
    u16::try_from(row_count).map_err(|_| Error::InvalidFileSize)?;
    let state_len = row_count
        .div_ceil(8)
        .checked_mul(bitmap_count)
        .ok_or(Error::InvalidFileSize)?;
    let ranks_len = column_rank_bytes(row_count)
        .checked_mul(ranked_columns)
        .ok_or(Error::InvalidFileSize)?;
    Ok(ColumnSerializedSizes {
        directory: 0,
        column_area: state_len
            .checked_add(ranks_len)
            .ok_or(Error::InvalidFileSize)?,
    })
}

struct BlockSizeProjection<'a, 'value> {
    model: Option<&'a BlockSizeModel>,
    entry: Option<&'a PreparedSplitEntry<'value>>,
}

struct BlockProjectionContext {
    physical_row_count: usize,
    has_columns: bool,
    raw_only: bool,
}

impl BlockSizeProjection<'_, '_> {
    fn project(&self, projected_cells: &mut Vec<ProjectedCellStats>) -> Result<ProjectedBlockSize> {
        projected_cells.clear();
        let context = self.context()?;
        if context.raw_only || !context.has_columns {
            return Ok(ProjectedBlockSize {
                serialized: ColumnSerializedSizes::default(),
                payload: ColumnSerializedSizes::default(),
                states: ColumnStateCounts::default(),
                raw_only: context.raw_only,
                columnized: false,
            });
        }
        projected_cells.reserve(self.pending_cells().len());
        let rows = context.physical_row_count;
        let (payload, column_count, states) = self.project_column_payload(rows, projected_cells)?;
        // Each observed state needs one bitmap. If the column is present on
        // every row, one state can be inferred from the other. Only columns
        // with a mixture of values and non-values need ranks.
        let bitmap_count = states.with_values + states.with_nulls - states.always_present;
        let ranked_columns = states.with_values - states.all_values;
        // AllValue derives its count from the row count. Columns without
        // values (AllNull and NullOrAbsent) omit the one-byte zero count.
        let implicit_count_bytes =
            states.all_values * var_u32_len(rows as u32) + (column_count - states.with_values);
        let mut serialized = payload;
        serialized.directory = serialized
            .directory
            .checked_sub(implicit_count_bytes)
            .ok_or(Error::InvalidFileSize)?;
        serialized.add(bitmap_state_sizes(rows, bitmap_count, ranked_columns)?)?;
        Ok(ProjectedBlockSize {
            serialized,
            payload,
            states,
            raw_only: false,
            columnized: true,
        })
    }

    fn context(&self) -> Result<BlockProjectionContext> {
        let physical_row_count = self
            .model
            .map_or(0, |model| model.row_count)
            .checked_add(usize::from(self.entry.is_some()))
            .ok_or(Error::InvalidFileSize)?;
        let pending = self
            .entry
            .filter(|entry| entry.row_v2_cells.is_some())
            .map_or(0, |entry| entry.input_value_len);
        let row_v2_input_bytes = self
            .model
            .map_or(0, |model| model.row_v2_input_bytes)
            .checked_add(pending)
            .ok_or(Error::InvalidFileSize)?;
        let table_not_eligible = self.model.is_some_and(|model| model.table_id.is_none())
            || self.entry.is_some_and(|entry| {
                entry.table_id.is_none()
                    || self
                        .model
                        .is_some_and(|model| model.table_id != entry.table_id)
            });
        if table_not_eligible || self.model.is_some_and(|model| model.raw_only) {
            return Ok(BlockProjectionContext {
                physical_row_count,
                has_columns: false,
                raw_only: true,
            });
        }
        let pending = self
            .entry
            .and_then(|entry| entry.row_v2_cells)
            .map_or(0, <[CellSpan]>::len);
        let row_v2_cell_count = self
            .model
            .map_or(0, |model| model.row_v2_cell_count)
            .checked_add(pending)
            .ok_or(Error::InvalidFileSize)?;
        let existing_column_count = self.model.map_or(0, |model| model.columns.len());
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
        let raw_only = physical_row_count > u16::MAX as usize
            || column_count > u16::MAX as usize
            || row_v2_input_bytes > MAX_COLUMNIZED_INPUT_BYTES
            || row_v2_cell_count > MAX_COLUMN_STATE_CELLS
            || matrix_size > MAX_COLUMN_STATE_CELLS;
        Ok(BlockProjectionContext {
            physical_row_count,
            has_columns: column_count != 0,
            raw_only,
        })
    }

    fn pending_cells(&self) -> &[CellSpan] {
        self.entry
            .and_then(|entry| entry.row_v2_cells)
            .unwrap_or(&[])
    }

    fn merged_column_count(&self) -> Result<usize> {
        let empty_columns = BTreeMap::new();
        let columns = self.model.map_or(&empty_columns, |model| &model.columns);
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

    fn project_column_payload(
        &self,
        rows: usize,
        projected_cells: &mut Vec<ProjectedCellStats>,
    ) -> Result<(ColumnSerializedSizes, usize, ColumnStateCounts)> {
        let empty_columns = BTreeMap::new();
        let columns = self.model.map_or(&empty_columns, |model| &model.columns);
        let mut payload = self
            .model
            .map_or(ColumnSerializedSizes::default(), |model| {
                model.column_payload_sizes
            });
        let mut column_count = columns.len();
        let mut states = self
            .model
            .map_or_else(ColumnStateCounts::default, |model| model.states);
        if self.entry.is_some() {
            states.always_present = 0;
            states.all_values = 0;
        }
        let empty_stats = ColumnSizeStats::default();
        let value = self.entry.map_or(&[][..], |entry| entry.value);
        let mut previous_pending_id = 0u32;
        let mut previous_new_id = 0u32;
        // Column IDs and RowV2 cell IDs are both sorted. A complete match is
        // common for fixed layouts and avoids a tree search for every cell.
        let aligned = columns.len() == self.pending_cells().len()
            && columns
                .keys()
                .copied()
                .eq(self.pending_cells().iter().map(|cell| cell.id));
        let mut aligned_columns = aligned.then(|| columns.values());
        for cell in self.pending_cells() {
            if cell.id == 0 || cell.id <= previous_pending_id {
                return Err(Error::InvalidFileSize);
            }
            previous_pending_id = cell.id;
            let existing = if let Some(columns) = aligned_columns.as_mut() {
                columns.next()
            } else {
                columns.get(&cell.id)
            };
            let stats = existing.unwrap_or(&empty_stats);
            let projected = stats.projected(Some((cell, value)))?;
            states.with_values += usize::from(stats.value_count == 0 && projected.value_count != 0);
            states.with_nulls += usize::from(stats.null_count == 0 && projected.null_count != 0);
            states.always_present +=
                usize::from(projected.value_count + projected.null_count == rows);
            states.all_values += usize::from(projected.value_count == rows);
            let new_sizes = if existing.is_some() && cell.state == CellState::Null {
                // A NULL adds no values and leaves the cached count unchanged.
                stats.payload_sizes
            } else {
                column_layout_sizes(ColumnEncodingLayout {
                    state_encoding: StateEncoding::Bitmaps,
                    ..projected.encoding_layout(rows)?
                })?
            };
            if existing.is_some() {
                if cell.state != CellState::Null {
                    payload.replace(stats.payload_sizes, new_sizes)?;
                }
            } else {
                payload.add(new_sizes)?;
                column_count += 1;
                let previous_existing_id = columns
                    .range(..cell.id)
                    .next_back()
                    .map_or(0, |(&id, _)| id);
                let previous_id = previous_existing_id.max(previous_new_id);
                let next_existing_id = columns
                    .range((Excluded(cell.id), Unbounded))
                    .next()
                    .map(|(&id, _)| id);
                // Inserting one ID replaces only the delta to its successor.
                let old_gap = next_existing_id.map_or(0, |next| var_u32_len(next - previous_id));
                let new_gap = var_u32_len(cell.id - previous_id)
                    + next_existing_id.map_or(0, |next| var_u32_len(next - cell.id));
                payload.replace(
                    ColumnSerializedSizes {
                        directory: old_gap,
                        column_area: 0,
                    },
                    ColumnSerializedSizes {
                        directory: new_gap,
                        column_area: 0,
                    },
                )?;
                previous_new_id = cell.id;
            }
            projected_cells.push(ProjectedCellStats {
                id: cell.id,
                stats: projected,
                payload_sizes: new_sizes,
            });
        }
        Ok((payload, column_count, states))
    }
}

struct ProspectiveBodySize {
    body: usize,
    layout: Option<HybridLayout>,
    projected_block: ProjectedBlockSize,
    pending_sparse_record_size: usize,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum HybridLayout {
    ColumnsOnly,
    RowsOnly,
    ImplicitMixed,
}

fn hybrid_mode_parameter(column_count: usize, row_end_width: usize) -> Result<u32> {
    let count = u32::try_from(column_count).map_err(|_| Error::InvalidFileSize)?;
    let width = u32::try_from(row_end_width).map_err(|_| Error::InvalidFileSize)?;
    count
        .checked_mul(1 << 8)
        .and_then(|parameter| parameter.checked_add(width))
        .ok_or(Error::InvalidFileSize)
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
    row_present_counts: Vec<u32>,
    row_v2_scratch: Vec<CellSpan>,
    projected_cells_scratch: Vec<ProjectedCellStats>,
    size_model: Option<BlockSizeModel>,
    layout: Option<HybridLayout>,
    total_key_size: usize,
    first_key_len: usize,
    key_lengths_equal: bool,
    total_user_meta_size: usize,
    first_user_meta_len: usize,
    user_meta_lengths_equal: bool,
    min_version: u64,
    max_version: u64,
    raw_value_size: usize,
    blob_count: usize,
    old_version_count: usize,
    estimated_body_size: usize,
    soft_estimated_size: usize,
    common_prefix_len: usize,
    error: Option<Error>,
    prepared_encoded_body: Option<Vec<u8>>,
    implicit_selected_ids: Vec<u32>,
    #[cfg(test)]
    force_columns_only_for_test: bool,
    #[cfg(test)]
    force_implicit_columns_for_test: Option<Vec<u32>>,
}

impl SplitColumnsBlockBuilder {
    #[cfg(test)]
    pub(super) fn force_columns_only_for_test(&mut self) {
        assert!(self.is_empty(), "force column layout before adding rows");
        self.force_columns_only_for_test = true;
    }

    /// Fixes the selected columns at seal time. An empty selection keeps all
    /// fields inline.
    #[cfg(test)]
    pub(super) fn force_implicit_columns_for_test(&mut self, ids: &[u32]) {
        assert!(self.is_empty(), "force implicit columns before adding rows");
        let mut ids = ids.to_vec();
        ids.sort_unstable();
        ids.dedup();
        self.force_implicit_columns_for_test = Some(ids);
    }

    /// Seed the selector with a row-only candidate without forcing the winner.
    #[cfg(test)]
    fn set_row_baseline_for_test(&mut self) -> Result<()> {
        assert!(!self.is_empty());
        self.layout = Some(HybridLayout::RowsOnly);
        let mut body = Vec::new();
        self.finish_body_into(&mut body)?;
        self.estimated_body_size = body.len();
        self.soft_estimated_size = self.soft_estimated_size.max(body.len());
        Ok(())
    }

    fn row_count(&self) -> usize {
        self.keys.length()
    }

    // Eligible rows have a validated canonical RowV2 representation, so the
    // input length and visited field count are also the reconstruction totals.
    fn row_summary_widths(&self, pending: Option<&PreparedSplitEntry<'_>>) -> (usize, usize) {
        let model = self.size_model.as_ref();
        let pending = pending.filter(|entry| entry.row_v2_cells.is_some());
        let max_len = model
            .map_or(0, |model| model.max_row_value_len)
            .max(pending.map_or(0, |entry| entry.input_value_len));
        let max_count = model.map_or(0, |model| model.max_row_present_count).max(
            pending
                .and_then(|entry| entry.row_v2_cells)
                .map_or(0, <[CellSpan]>::len),
        );
        (
            packed_width(max_len as u64, &[1, 2, 4]),
            packed_width(max_count as u64, &[1, 2, 4]),
        )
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
            .ok();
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
            // Keep a useful single-table column block when the next table
            // would otherwise turn all of its rows into Raw values.
            let crosses_table = self
                .size_model
                .as_ref()
                .is_some_and(|model| model.table_id.is_some() && model.table_id != entry.table_id);
            if allow_rotate
                && crosses_table
                && self.layout.is_some()
                && self.estimated_body_size > target_block_size / TABLE_BOUNDARY_CUT_TARGET_DIVISOR
            {
                return Ok(BlockAdmission::Rotate);
            }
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
        self.record_size_model(
            key,
            &entry,
            prospective.projected_block,
            projected_cells,
            prospective.pending_sparse_record_size,
        )?;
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
        self.row_present_counts.push(
            u32::try_from(entry.row_v2_cells.map_or(0, <[CellSpan]>::len))
                .map_err(|_| Error::InvalidFileSize)?,
        );
        self.common_prefix_len = key_diff_idx(self.first_key(), self.last_key());
        self.estimated_body_size = prospective.body;
        self.soft_estimated_size = self.soft_estimated_size.max(prospective.body);
        self.layout = prospective.layout;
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
                layout: None,
                projected_block: ProjectedBlockSize {
                    serialized: ColumnSerializedSizes::default(),
                    payload: ColumnSerializedSizes::default(),
                    states: ColumnStateCounts::default(),
                    raw_only: false,
                    columnized: false,
                },
                pending_sparse_record_size: 0,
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
        let key_lengths_equal = current_rows == 0
            || (self.key_lengths_equal
                && pending.is_none_or(|(key, _)| key.len() == self.first_key_len));
        let key_end_width = if key_lengths_equal {
            KEY_SUFFIX_FIXED
        } else {
            packed_width(u64::from(key_suffix_size_u32), &[2, 4])
        };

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

        let current_model = self.size_model.as_ref();
        let projected_block = BlockSizeProjection {
            model: current_model,
            entry: pending.map(|(_, entry)| entry),
        }
        .project(projected_cells)?;
        let pending_row_v2_bytes = pending.map_or(0, |(_, entry)| {
            usize::from(entry.row_v2_cells.is_some()) * entry.input_value_len
        });
        let row_v2_bytes = current_model
            .map_or(0, |model| model.row_v2_input_bytes)
            .checked_add(pending_row_v2_bytes)
            .ok_or(Error::InvalidFileSize)?;
        let non_row_v2_raw_bytes = self
            .raw_value_size
            .checked_add(pending.map_or(0, |(_, entry)| {
                usize::from(entry.kind == RecordKind::RawValue && entry.row_v2_cells.is_none())
                    * entry.input_value_len
            }))
            .ok_or(Error::InvalidFileSize)?;
        let raw_value_bytes = non_row_v2_raw_bytes
            .checked_add(row_v2_bytes)
            .ok_or(Error::InvalidFileSize)?;
        let raw_value_count = current_model
            .map_or(0, |model| model.raw_value_count)
            .checked_add(usize::from(
                pending.is_some_and(|(_, entry)| entry.kind == RecordKind::RawValue),
            ))
            .ok_or(Error::InvalidFileSize)?;
        let non_row_v2_raw_count = current_model
            .map_or(0, |model| model.non_row_v2_raw_value_count)
            .checked_add(usize::from(pending.is_some_and(|(_, entry)| {
                entry.kind == RecordKind::RawValue && entry.row_v2_cells.is_none()
            })))
            .ok_or(Error::InvalidFileSize)?;
        let pending_sparse_record_size = match pending.and_then(|(_, entry)| entry.row_v2_cells) {
            Some(cells) => sparse_record_len(cells)?,
            None => 0,
        };
        let sparse_record_size = current_model
            .map_or(0, |model| model.sparse_record_size)
            .checked_add(pending_sparse_record_size)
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

        let mut shared_size = HEADER_LEN;
        for section_size in [
            common_prefix_len,
            row_count
                .checked_mul(key_end_width)
                .ok_or(Error::InvalidFileSize)?,
            row_count
                .checked_mul(version_width)
                .ok_or(Error::InvalidFileSize)?,
            row_count,
            rank_checkpoint_size,
            key_suffix_size,
            old_arena_size,
            user_meta_arena_size,
            blob_arena_size,
        ] {
            add_size(&mut shared_size, section_size)?;
        }
        let (row_value_len_width, row_present_count_width) =
            self.row_summary_widths(pending.map(|(_, entry)| entry));
        let row_summaries_size = row_count
            .checked_mul(row_value_len_width + row_present_count_width)
            .ok_or(Error::InvalidFileSize)?;
        let body_for = |hybrid: bool,
                        value_count: usize,
                        value_bytes: usize,
                        mode_directory: usize,
                        mode_area: usize|
         -> Result<usize> {
            let value_bytes_u32 = u32::try_from(value_bytes).map_err(|_| Error::InvalidFileSize)?;
            let width = packed_width(u64::from(value_bytes_u32), &[2, 4]);
            let offsets = value_count
                .checked_mul(width)
                .ok_or(Error::InvalidFileSize)?;
            checked_sum(&[
                shared_size,
                if hybrid { row_summaries_size } else { 0 },
                offsets,
                value_bytes,
                mode_directory,
                mode_area,
            ])
        };
        let raw_body = body_for(false, raw_value_count, raw_value_bytes, 0, 0)?;
        #[cfg(test)]
        let force_columns_only = self.force_columns_only_for_test;
        #[cfg(not(test))]
        let force_columns_only = false;
        let mut transformed = None;
        if !projected_block.raw_only {
            if projected_block.columnized {
                let dense_body = body_for(
                    true,
                    non_row_v2_raw_count,
                    non_row_v2_raw_bytes,
                    projected_block.serialized.directory,
                    projected_block.serialized.column_area,
                )?;
                transformed = Some((HybridLayout::ColumnsOnly, dense_body));
            }
            if row_v2_bytes != 0 && !force_columns_only {
                let sparse_bytes_u32 =
                    u32::try_from(sparse_record_size).map_err(|_| Error::InvalidFileSize)?;
                let sparse_width = packed_width(u64::from(sparse_bytes_u32), &[2, 4]);
                let sparse_ends_size = row_count
                    .checked_mul(sparse_width)
                    .ok_or(Error::InvalidFileSize)?;
                let sparse_body = body_for(
                    true,
                    non_row_v2_raw_count,
                    non_row_v2_raw_bytes,
                    sparse_ends_size,
                    sparse_record_size,
                )?;
                if transformed.is_none_or(|(_, best_size)| sparse_body < best_size) {
                    transformed = Some((HybridLayout::RowsOnly, sparse_body));
                }
            }
        }
        let (layout, body_size) = match transformed {
            Some((layout, transformed_body))
                if force_columns_only
                    || transformed_body
                        .checked_add(MIN_TRANSFORM_SAVINGS_BYTES)
                        .is_some_and(|size| size <= raw_body) =>
            {
                (Some(layout), transformed_body)
            }
            _ => (None, raw_body),
        };
        u32::try_from(body_size).map_err(|_| Error::InvalidFileSize)?;
        Ok(ProspectiveBodySize {
            body: body_size,
            layout,
            projected_block,
            pending_sparse_record_size,
        })
    }

    fn record_size_model(
        &mut self,
        key: &[u8],
        entry: &PreparedSplitEntry<'_>,
        projected_block: ProjectedBlockSize,
        projected_cells: &[ProjectedCellStats],
        pending_sparse_record_size: usize,
    ) -> Result<()> {
        let row = self.row_count();
        let model = self
            .size_model
            .get_or_insert_with(|| BlockSizeModel::new(entry.table_id));
        model.add_row(
            entry,
            projected_block,
            projected_cells,
            pending_sparse_record_size,
        )?;
        self.total_key_size = self
            .total_key_size
            .checked_add(key.len())
            .ok_or(Error::InvalidFileSize)?;
        self.total_user_meta_size = self
            .total_user_meta_size
            .checked_add(entry.user_meta_len)
            .ok_or(Error::InvalidFileSize)?;
        if row == 0 {
            self.first_key_len = key.len();
            self.key_lengths_equal = true;
            self.first_user_meta_len = entry.user_meta_len;
            self.user_meta_lengths_equal = true;
            self.min_version = entry.version;
            self.max_version = entry.version;
        } else {
            self.key_lengths_equal &= key.len() == self.first_key_len;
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

    /// Parses each original row once and routes its cells to the selected
    /// columns or the inline row record. `None` selects every column and
    /// omits row records.
    fn encode_column_sections(
        &self,
        row_kinds: &[RecordKind],
        selected: Option<&[u32]>,
        section_1: &mut Vec<u8>,
        section_2: &mut Vec<u8>,
    ) -> Result<u32> {
        let model = self.size_model.as_ref().ok_or(Error::InvalidFileSize)?;
        let row_count = model.row_count;
        if model.raw_only || model.columns.is_empty() {
            return Err(Error::InvalidFileSize);
        }
        if selected.is_some_and(<[u32]>::is_empty) {
            return Err(Error::InvalidFileSize);
        }
        let has_row_records = selected.is_some();
        let mut selected_ids = selected.unwrap_or(&[]).iter().copied().peekable();
        let mut inputs = Vec::with_capacity(selected.map_or(model.columns.len(), <[u32]>::len));
        for (&id, stats) in &model.columns {
            if has_row_records {
                match selected_ids.peek().copied() {
                    Some(selected_id) if selected_id < id => return Err(Error::InvalidFileSize),
                    Some(selected_id) if selected_id == id => {
                        selected_ids.next();
                    }
                    _ => continue,
                }
            }
            let layout = stats.projected(None)?.encoding_layout(row_count)?;
            inputs.push(ColumnInput {
                dictionary: match &stats.distinct_values {
                    DistinctValues::Repeated(map) => Some(map),
                    DistinctValues::Unique(_) => None,
                },
                id,
                layout,
                states: vec![CellState::Absent; row_count],
                values: Vec::with_capacity(layout.value_count as usize),
            });
        }
        if selected_ids.next().is_some() {
            return Err(Error::InvalidFileSize);
        }

        let mut ends = Vec::with_capacity(if has_row_records { row_count } else { 0 });
        let mut cells = Vec::new();
        for (row, kind) in row_kinds.iter().enumerate() {
            if *kind == RecordKind::RowV2Columns {
                let value = self.values.get_entry(row);
                if !prepare_row_v2(value, &mut cells) {
                    return Err(Error::InvalidFileSize);
                }
                // Both ID streams are sorted. Compact the remaining inline
                // cells in place while collecting column values in row order.
                let mut column_index = 0;
                let mut inline_count = 0;
                for index in 0..cells.len() {
                    let cell = cells[index];
                    while column_index < inputs.len() && inputs[column_index].id < cell.id {
                        column_index += 1;
                    }
                    if column_index < inputs.len() && inputs[column_index].id == cell.id {
                        let column = &mut inputs[column_index];
                        column.states[row] = cell.state;
                        if cell.state == CellState::Value {
                            column.values.push(cell.value(value)?);
                        }
                    } else {
                        cells[inline_count] = cell;
                        inline_count += 1;
                    }
                }
                if has_row_records {
                    append_sparse_record(section_2, value, &cells[..inline_count])?;
                } else if inline_count != 0 {
                    return Err(Error::InvalidFileSize);
                }
            }
            if has_row_records {
                ends.push(u32::try_from(section_2.len()).map_err(|_| Error::InvalidFileSize)?);
            }
        }
        let row_end_width = if has_row_records {
            let width = packed_width(section_2.len() as u64, &[2, 4]);
            encode_bounded_ends_byte_planes(section_1, &ends, width)?;
            width
        } else {
            0
        };
        let columns = inputs
            .into_iter()
            .map(|input| {
                encode_column(
                    input.dictionary,
                    input.id,
                    &input.states,
                    &input.values,
                    input.layout,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        encode_column_run(&columns, section_1, section_2)?;
        hybrid_mode_parameter(columns.len(), row_end_width)
    }

    // Return the original raw-size selection and additional (ID, absent count)
    // overlap candidates, ordered by their potential gain.
    // Overlap only justifies a trial; it is not a compressed-size estimate.
    fn implicit_column_choices(&self, compression_tp: u8) -> Result<(Vec<u32>, Vec<(u32, usize)>)> {
        let model = self.size_model.as_ref().ok_or(Error::InvalidFileSize)?;
        let eligible_rows = self.row_v2.iter().filter(|&&row| row).count();
        let mut row_savings = HashMap::<u32, usize>::default();
        let mut cells = Vec::new();
        for row in 0..self.row_count() {
            if !self.row_v2[row] {
                continue;
            }
            if !prepare_row_v2(self.values.get_entry(row), &mut cells) {
                return Err(Error::InvalidFileSize);
            }
            if cells.is_empty() {
                continue;
            }
            let count = u32::try_from(cells.len()).map_err(|_| Error::InvalidFileSize)?;
            let count_saving = var_u32_len(count) - var_u32_len(count - 1);
            for (index, cell) in cells.iter().enumerate() {
                let previous_id = if index == 0 { 0 } else { cells[index - 1].id };
                let delta = cell.id - previous_id;
                let tag = (u64::from(delta) << 1) | u64::from(cell.state == CellState::Null);
                let mut saved = var_u64_len(tag)
                    .checked_add(count_saving)
                    .ok_or(Error::InvalidFileSize)?;
                if cell.state == CellState::Value {
                    saved = checked_sum(&[
                        saved,
                        var_u32_len(cell.value_len),
                        cell.value_len as usize,
                    ])?;
                }
                if let Some(next) = cells.get(index + 1) {
                    let next_null = u64::from(next.state == CellState::Null);
                    let old_tag = (u64::from(next.id - cell.id) << 1) | next_null;
                    let new_tag = (u64::from(next.id - previous_id) << 1) | next_null;
                    saved = saved
                        .checked_add(var_u64_len(old_tag))
                        .ok_or(Error::InvalidFileSize)?
                        .saturating_sub(var_u64_len(new_tag));
                }
                let total = row_savings.entry(cell.id).or_default();
                add_size(total, saved)?;
            }
        }

        let mut choices = Vec::new();
        let mut grouping_choices = Vec::new();
        for (&id, stats) in &model.columns {
            let projected = stats.projected(None)?;
            let layout = projected.encoding_layout(model.row_count)?;
            let sizes = column_layout_sizes(layout)?;
            let column_bytes = checked_sum(&[
                var_u32_len(id),
                sizes.directory,
                sizes.column_area,
                layout.state_len,
                layout.ranks_len,
            ])?;
            let saved = row_savings.get(&id).copied().unwrap_or(0);
            let (candidates, priority) = if saved > column_bytes {
                (&mut choices, saved - column_bytes)
            } else if compression_tp != NO_COMPRESSION {
                // Only count overlap in bytes still present after value encoding.
                // Dictionary/constant encoding has already removed repeated values.
                let overlap = match layout.value_encoding {
                    ValueEncoding::FixedWidth
                    | ValueEncoding::Offset16
                    | ValueEncoding::Offset32 => projected.base_overlap,
                    ValueEncoding::Dictionary => projected.dictionary_overlap,
                    ValueEncoding::Constant | ValueEncoding::NoValues => 0,
                };
                let potential = overlap.saturating_sub(column_bytes - saved);
                if potential == 0 {
                    continue;
                }
                (&mut grouping_choices, potential)
            } else {
                continue;
            };
            let present = projected
                .value_count
                .checked_add(projected.null_count)
                .ok_or(Error::InvalidFileSize)?;
            let absent = eligible_rows
                .checked_sub(present)
                .ok_or(Error::InvalidFileSize)?;
            candidates.push((id, priority, absent));
        }
        for choices in [&mut choices, &mut grouping_choices] {
            choices.sort_unstable_by(|left, right| {
                right.1.cmp(&left.1).then_with(|| left.0.cmp(&right.0))
            });
        }
        let mut selected = Vec::new();
        self.extend_implicit_columns(
            &mut selected,
            choices.into_iter().map(|(id, _, absent)| (id, absent)),
        )?;
        Ok((
            selected,
            grouping_choices
                .into_iter()
                .map(|(id, _, absent)| (id, absent))
                .collect(),
        ))
    }

    // Both lists are disjoint: additional candidates were excluded by raw size.
    // Apply the budget to the complete set, including the previous winner.
    fn extend_implicit_columns(
        &self,
        selected: &mut Vec<u32>,
        candidates: impl Iterator<Item = (u32, usize)>,
    ) -> Result<()> {
        let model = self.size_model.as_ref().ok_or(Error::InvalidFileSize)?;
        let mut empty_probes = 0usize;
        if !selected.is_empty() {
            let eligible_rows = self.row_v2.iter().filter(|&&row| row).count();
            for &id in selected.iter() {
                let stats = model.columns.get(&id).ok_or(Error::InvalidFileSize)?;
                let present = stats
                    .value_count
                    .checked_add(stats.null_count)
                    .ok_or(Error::InvalidFileSize)?;
                let absent = eligible_rows
                    .checked_sub(present)
                    .ok_or(Error::InvalidFileSize)?;
                empty_probes = empty_probes
                    .checked_add(absent)
                    .ok_or(Error::InvalidFileSize)?;
            }
        }
        for (id, absent) in candidates {
            let next_probes = empty_probes
                .checked_add(absent)
                .ok_or(Error::InvalidFileSize)?;
            let next_state_cells = model
                .row_count
                .checked_mul(selected.len() + 1)
                .ok_or(Error::InvalidFileSize)?;
            if next_probes > model.row_v2_cell_count || next_state_cells > MAX_COLUMN_STATE_CELLS {
                continue;
            }
            selected.push(id);
            empty_probes = next_probes;
        }
        selected.sort_unstable();
        Ok(())
    }

    fn encode_layout_candidate(
        &mut self,
        layout: Option<HybridLayout>,
        implicit_ids: &[u32],
        compression_tp: u8,
        compression_lvl: i32,
        max_uncompressed_size: usize,
    ) -> Result<Option<(usize, Vec<u8>)>> {
        self.layout = layout;
        self.implicit_selected_ids.clear();
        self.implicit_selected_ids.extend_from_slice(implicit_ids);
        let mut body = Vec::new();
        self.finish_body_into(&mut body)?;
        if body.len() > max_uncompressed_size {
            return Ok(None);
        }
        let mut encoded = Vec::new();
        encode_block_body(&body, compression_tp, compression_lvl, &mut encoded)?;
        Ok(Some((body.len(), encoded)))
    }

    fn choose_final_layout(
        &mut self,
        compression_tp: u8,
        compression_lvl: i32,
        max_uncompressed_size: usize,
    ) -> Result<()> {
        self.prepared_encoded_body = None;
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        #[cfg(test)]
        if let Some(ids) = self.force_implicit_columns_for_test.clone() {
            let layout = if ids.is_empty() {
                HybridLayout::RowsOnly
            } else {
                HybridLayout::ImplicitMixed
            };
            let (size, encoded) = self
                .encode_layout_candidate(
                    Some(layout),
                    &ids,
                    compression_tp,
                    compression_lvl,
                    max_uncompressed_size,
                )?
                .ok_or(Error::InvalidFileSize)?;
            self.estimated_body_size = size;
            self.soft_estimated_size = self.soft_estimated_size.max(size);
            self.prepared_encoded_body = Some(encoded);
            return Ok(());
        }
        #[cfg(test)]
        if self.force_columns_only_for_test {
            return Ok(());
        }
        if self
            .size_model
            .as_ref()
            .is_none_or(|model| model.raw_only || model.columns.is_empty())
        {
            return Ok(());
        }
        let (selected, grouping_choices) = self.implicit_column_choices(compression_tp)?;
        let original_layout = self.layout;
        let model = self.size_model.as_ref().ok_or(Error::InvalidFileSize)?;
        let column_count = model.columns.len();
        let eligible_rows = self.row_v2.iter().filter(|&&row| row).count();
        let all_absent = model.columns.values().try_fold(0usize, |sum, stats| {
            let present = stats
                .value_count
                .checked_add(stats.null_count)
                .ok_or(Error::InvalidFileSize)?;
            sum.checked_add(
                eligible_rows
                    .checked_sub(present)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)
        })?;
        let mut baseline_layout = if matches!(original_layout, Some(HybridLayout::ColumnsOnly))
            && all_absent > model.row_v2_cell_count
        {
            Some(HybridLayout::RowsOnly)
        } else {
            original_layout
        };
        let candidate_layout = if selected.is_empty() {
            None
        } else if selected.len() == column_count {
            Some(HybridLayout::ColumnsOnly)
        } else {
            Some(HybridLayout::ImplicitMixed)
        };
        if candidate_layout.is_none()
            && baseline_layout == original_layout
            && (grouping_choices.is_empty() || baseline_layout == Some(HybridLayout::ColumnsOnly))
        {
            return Ok(());
        }
        if matches!(
            (baseline_layout, candidate_layout),
            (
                Some(HybridLayout::ColumnsOnly),
                Some(HybridLayout::ColumnsOnly)
            )
        ) {
            return Ok(());
        }
        let baseline = self.encode_layout_candidate(
            baseline_layout,
            &[],
            compression_tp,
            compression_lvl,
            max_uncompressed_size,
        )?;
        let (baseline_size, baseline_encoded) = if let Some(encoded) = baseline {
            encoded
        } else {
            // The row layout can exceed the hard limit even when the original
            // column layout fits. Keep the already valid original layout.
            baseline_layout = original_layout;
            self.encode_layout_candidate(
                baseline_layout,
                &[],
                compression_tp,
                compression_lvl,
                max_uncompressed_size,
            )?
            .ok_or(Error::InvalidFileSize)?
        };
        let mut chosen_size = baseline_size;
        let mut chosen_encoded = baseline_encoded;
        if let Some(candidate_layout) = candidate_layout {
            if let Some((candidate_size, candidate_encoded)) = self.encode_layout_candidate(
                Some(candidate_layout),
                &selected,
                compression_tp,
                compression_lvl,
                max_uncompressed_size,
            )? {
                if candidate_encoded
                    .len()
                    .checked_add(MIN_TRANSFORM_SAVINGS_BYTES)
                    .is_some_and(|size| size <= chosen_encoded.len())
                {
                    chosen_size = candidate_size;
                    chosen_encoded = candidate_encoded;
                } else {
                    self.layout = baseline_layout;
                    self.implicit_selected_ids.clear();
                }
            } else {
                self.layout = baseline_layout;
                self.implicit_selected_ids.clear();
            }
        }
        if !grouping_choices.is_empty() && self.layout != Some(HybridLayout::ColumnsOnly) {
            let previous_layout = self.layout;
            let previous_ids = self.implicit_selected_ids.clone();
            let mut extended = previous_ids.clone();
            self.extend_implicit_columns(&mut extended, grouping_choices.into_iter())?;
            if extended.len() > previous_ids.len() {
                let layout = if extended.len() == column_count {
                    HybridLayout::ColumnsOnly
                } else {
                    HybridLayout::ImplicitMixed
                };
                // Preserve the original selector's compressed winner. An overlap
                // guess must never discard a compression win already measured.
                let candidate = self.encode_layout_candidate(
                    Some(layout),
                    &extended,
                    compression_tp,
                    compression_lvl,
                    max_uncompressed_size,
                )?;
                if let Some((size, encoded)) = candidate.filter(|(_, encoded)| {
                    encoded
                        .len()
                        .checked_add(MIN_TRANSFORM_SAVINGS_BYTES)
                        .is_some_and(|size| size <= chosen_encoded.len())
                }) {
                    chosen_size = size;
                    chosen_encoded = encoded;
                } else {
                    self.layout = previous_layout;
                    self.implicit_selected_ids = previous_ids;
                }
            }
        }
        self.estimated_body_size = chosen_size;
        self.soft_estimated_size = self.soft_estimated_size.max(chosen_size);
        self.prepared_encoded_body = Some(chosen_encoded);
        Ok(())
    }

    fn finish_body_into(&self, body: &mut Vec<u8>) -> Result<()> {
        let row_count = self.row_count();
        if row_count == 0 {
            return Err(Error::Other(
                "cannot finish an empty Split block".to_owned(),
            ));
        }
        let layout = self.layout;
        let mode = if layout.is_some() {
            BlockMode::Hybrid
        } else {
            BlockMode::Raw
        };
        let (row_value_len_width, row_present_count_width) = if mode == BlockMode::Hybrid {
            self.row_summary_widths(None)
        } else {
            (0, 0)
        };
        let mut row_kinds = self.kinds.clone();
        if mode != BlockMode::Raw {
            for (row, kind) in row_kinds.iter_mut().enumerate() {
                if *kind == RecordKind::RawValue && self.row_v2[row] {
                    *kind = RecordKind::RowV2Columns;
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

        let mut mode_section_1 = Vec::new();
        let mut mode_section_2 = Vec::new();
        let mode_parameter = match layout {
            None => 0,
            Some(HybridLayout::ColumnsOnly) => self.encode_column_sections(
                &row_kinds,
                None,
                &mut mode_section_1,
                &mut mode_section_2,
            )?,
            Some(HybridLayout::RowsOnly) => {
                let mut ends = Vec::with_capacity(row_count);
                let mut cells = Vec::new();
                for row in 0..row_count {
                    if row_kinds[row] == RecordKind::RowV2Columns {
                        let value = self.values.get_entry(row);
                        if !prepare_row_v2(value, &mut cells) {
                            return Err(Error::InvalidFileSize);
                        }
                        append_sparse_record(&mut mode_section_2, value, &cells)?;
                    }
                    ends.push(
                        u32::try_from(mode_section_2.len()).map_err(|_| Error::InvalidFileSize)?,
                    );
                }
                let width = packed_width(mode_section_2.len() as u64, &[2, 4]);
                encode_bounded_ends_byte_planes(&mut mode_section_1, &ends, width)?;
                width as u32
            }
            Some(HybridLayout::ImplicitMixed) => self.encode_column_sections(
                &row_kinds,
                Some(&self.implicit_selected_ids),
                &mut mode_section_1,
                &mut mode_section_2,
            )?,
        };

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
        let key_end_width = if self.key_lengths_equal {
            KEY_SUFFIX_FIXED
        } else {
            packed_width(key_end as u64, &[2, 4])
        };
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
        encode_key_ends_byte_planes(&mut key_ends, &key_ends_u32, key_end_width)?;
        encode_byte_planes(&mut version_deltas, row_count, version_width, |row| {
            self.versions
                .get(row)
                .copied()
                .ok_or(Error::InvalidFileSize)?
                .checked_sub(min_version)
                .ok_or(Error::InvalidFileSize)
        })?;
        let mut row_value_lengths = Vec::new();
        let mut row_present_counts = Vec::new();
        if mode == BlockMode::Hybrid {
            encode_byte_planes(
                &mut row_value_lengths,
                row_count,
                row_value_len_width,
                |row| {
                    if row_kinds[row] == RecordKind::RowV2Columns {
                        u64::try_from(self.values.get_entry(row).len())
                            .map_err(|_| Error::InvalidFileSize)
                    } else {
                        Ok(0)
                    }
                },
            )?;
            encode_byte_planes(
                &mut row_present_counts,
                row_count,
                row_present_count_width,
                |row| {
                    if row_kinds[row] == RecordKind::RowV2Columns {
                        self.row_present_counts
                            .get(row)
                            .copied()
                            .map(u64::from)
                            .ok_or(Error::InvalidFileSize)
                    } else {
                        Ok(0)
                    }
                },
            )?;
        }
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
        let mode_section_1_offset = checked_sum(&[
            row_area_offset,
            key_ends.len(),
            version_deltas.len(),
            tags.len(),
            row_value_lengths.len(),
            row_present_counts.len(),
            raw_value_offsets.len(),
            rank_entries.len(),
        ])?;
        let mode_section_2_offset = mode_section_1_offset
            .checked_add(mode_section_1.len())
            .ok_or(Error::InvalidFileSize)?;
        let key_offset = mode_section_2_offset
            .checked_add(mode_section_2.len())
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
            mode_section_1_offset,
            mode_section_2_offset,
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
        body.reserve(body_len);
        body.resize(
            body_start
                .checked_add(HEADER_LEN)
                .ok_or(Error::InvalidFileSize)?,
            0,
        );
        let header = &mut body[body_start..body_start + HEADER_LEN];
        header[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()]
            .copy_from_slice(SPLIT_COLUMNS_BLOCK_MAGIC);
        let flags = if mode != BlockMode::Raw {
            HAS_COLUMNS_FLAG | HAS_ROW_SUMMARIES_FLAG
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
        header[HEADER_BLOCK_MODE_OFFSET] = mode as u8;
        header[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET] = row_value_len_width as u8;
        header[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET] = row_present_count_width as u8;
        LittleEndian::write_u32(&mut header[HEADER_MODE_PARAMETER_OFFSET..], mode_parameter);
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
            (HEADER_MODE_SECTION_1_OFFSET, mode_section_1_offset),
            (HEADER_MODE_SECTION_2_OFFSET, mode_section_2_offset),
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
        body.extend_from_slice(&row_value_lengths);
        body.extend_from_slice(&row_present_counts);
        body.extend_from_slice(&raw_value_offsets);
        body.extend_from_slice(&rank_entries);
        body.extend_from_slice(&mode_section_1);
        body.extend_from_slice(&mode_section_2);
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
        if column.state_encoding.has_ranks() {
            put_var_u32(directory, column.value_count);
        }
        if column.aux != 0 {
            put_var_u32(directory, column.aux);
        }
        if !column.state.is_empty() {
            area.extend_from_slice(&column.state);
            area.extend_from_slice(&column.ranks);
        }
        if let Some(inline_value) = &column.inline_value {
            put_var_u32(
                directory,
                u32::try_from(inline_value.len()).map_err(|_| Error::InvalidFileSize)?,
            );
            directory.extend_from_slice(inline_value);
        } else if column.value_count != 0 {
            area.extend_from_slice(&column.values);
            if column.value_encoding != ValueEncoding::FixedWidth {
                put_var_u32(
                    directory,
                    u32::try_from(column.values.len()).map_err(|_| Error::InvalidFileSize)?,
                );
            }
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
                self.soft_estimated_size = self.soft_estimated_size.max(self.estimated_body_size);
            }
        }
    }

    fn uncompressed_size(&self) -> usize {
        self.estimated_body_size
    }

    fn estimated_size(&self) -> usize {
        self.soft_estimated_size
    }

    fn prepare_finish(
        &mut self,
        compression_tp: u8,
        compression_lvl: i32,
        max_uncompressed_size: usize,
    ) -> Result<()> {
        self.choose_final_layout(compression_tp, compression_lvl, max_uncompressed_size)
    }

    fn take_prepared_encoded_body(&mut self) -> Option<Vec<u8>> {
        self.prepared_encoded_body.take()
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
        self.row_present_counts.clear();
        self.row_v2_scratch.clear();
        self.projected_cells_scratch.clear();
        self.size_model = None;
        self.layout = None;
        self.implicit_selected_ids.clear();
        self.total_key_size = 0;
        self.first_key_len = 0;
        self.key_lengths_equal = false;
        self.total_user_meta_size = 0;
        self.first_user_meta_len = 0;
        self.user_meta_lengths_equal = false;
        self.min_version = 0;
        self.max_version = 0;
        self.raw_value_size = 0;
        self.blob_count = 0;
        self.old_version_count = 0;
        self.estimated_body_size = 0;
        self.soft_estimated_size = 0;
        self.common_prefix_len = 0;
        self.error = None;
        self.prepared_encoded_body = None;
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
