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

//! Wire codec and lazy shared view of a SplitColumnsBlock body.
//!
//! The wire separates row metadata by access frequency. Key ends, version
//! deltas and record tags are fixed-width streams and remain directly
//! addressable. RawValue cumulative ends, old-version links, user metadata,
//! and payload ordinals are derived from sparse streams only when a selected
//! row needs them. Each body chooses Raw or Hybrid. Hybrid row records list
//! only present cells owned by the row area; selected column IDs are omitted
//! there and located through the per-row state in the column directory. A
//! test-only referenced layout retains row IDs and points some values into
//! column arrays.

#[cfg(test)]
use std::sync::atomic::{AtomicUsize, Ordering};
use std::{
    convert::TryFrom,
    sync::{Arc, OnceLock},
};

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, Bytes};
use tidb_query_common::storage::{
    self, ColumnReader, RequestedColumns, RowBlock, RowCell, RowValue,
};
use tidb_query_datatype::codec::row::v2::CODEC_VERSION as ROW_V2_VERSION;

use crate::table::{
    BIT_BLOB_REF, BIT_DELETE, BIT_HAS_OLD_VERSION, Error, InnerKey, Result, VALUE_VERSION_LEN,
    Value,
};

pub(super) const SPLIT_COLUMNS_BLOCK_MAGIC: &[u8; 4] = b"SPLT";

pub(super) const HEADER_LEN: usize = 70;
pub(super) const RANK_CHECKPOINT_STRIDE: usize = 64;
const KEY_END_CHECKPOINT_STRIDE: usize = 64;
const VALUE_END_CHECKPOINT_STRIDE: usize = 64;
// Rank entries contain cumulative RawValue ordinals, BlobRef ordinals, and
// old-version counts. Integrity follows the outer SST block-checksum contract,
// matching Block V1.
pub(super) const ROW_RANK_ENTRY_LEN: usize = 3 * std::mem::size_of::<u32>();
pub(super) const COLUMN_RANK_ENTRY_LEN: usize = std::mem::size_of::<u32>();
pub(super) const BLOB_REF_WIRE_LEN: usize = 20;
pub(super) const MAX_COLUMNIZED_INPUT_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_COLUMN_STATE_CELLS: usize = 16 * 1024 * 1024;
const ROW_V2_HEADER_LEN: usize = 6;
// Keep common inline lengths in the token itself. Remaining non-escape tokens
// encode small ordinals into the selected column's value array.
pub(super) const HYBRID_INLINE_MAX_LEN: u8 = 7;
pub(super) const HYBRID_LONG_INLINE_TOKEN: u8 = 8;
pub(super) const HYBRID_EXTERNAL_BASE_TOKEN: u8 = 9;
pub(super) const HYBRID_EXTERNAL_ESCAPE_TOKEN: u8 = u8::MAX;
// This layout is retained only for test comparisons with the implicit-column
// mixed layout. The lower bits keep the normal column-count/row-width fields.
pub(super) const HYBRID_REFERENCED_FLAG: u32 = 1 << 31;

pub(super) const HAS_COLUMNS_FLAG: u16 = 1 << 0;
pub(super) const HAS_BLOB_REFS_FLAG: u16 = 1 << 1;
pub(super) const HAS_OLD_VERSIONS_FLAG: u16 = 1 << 2;
pub(super) const HAS_USER_METAS_FLAG: u16 = 1 << 3;
pub(super) const HAS_ROW_SUMMARIES_FLAG: u16 = 1 << 4;
pub(super) const KNOWN_FLAGS: u16 = HAS_COLUMNS_FLAG
    | HAS_BLOB_REFS_FLAG
    | HAS_OLD_VERSIONS_FLAG
    | HAS_USER_METAS_FLAG
    | HAS_ROW_SUMMARIES_FLAG;
pub(super) const KNOWN_META_BITS: u8 = BIT_DELETE | BIT_HAS_OLD_VERSION | BIT_BLOB_REF;

pub(super) const HEADER_MAGIC_OFFSET: usize = 0;
pub(super) const HEADER_FLAGS_OFFSET: usize = 4;
pub(super) const HEADER_ROW_COUNT_OFFSET: usize = 6;
pub(super) const HEADER_BLOCK_MODE_OFFSET: usize = 10;
pub(super) const HEADER_ROW_VALUE_LEN_WIDTH_OFFSET: usize = 11;
pub(super) const HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET: usize = 12;
pub(super) const HEADER_COMMON_PREFIX_LEN_OFFSET: usize = 14;
pub(super) const HEADER_KEY_END_WIDTH_OFFSET: usize = 18;
pub(super) const HEADER_VERSION_WIDTH_OFFSET: usize = 19;
pub(super) const HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET: usize = 20;
pub(super) const HEADER_USER_META_MODE_OFFSET: usize = 21;
pub(super) const HEADER_VERSION_BASE_OFFSET: usize = 22;
pub(super) const HEADER_ROW_AREA_OFFSET: usize = 30;
pub(super) const HEADER_MODE_PARAMETER_OFFSET: usize = 34;
pub(super) const HEADER_MODE_SECTION_1_OFFSET: usize = 38;
pub(super) const HEADER_MODE_SECTION_2_OFFSET: usize = 42;
pub(super) const HEADER_KEY_SUFFIXES_OFFSET: usize = 46;
pub(super) const HEADER_OLD_VERSIONS_OFFSET: usize = 50;
pub(super) const HEADER_USER_METAS_OFFSET: usize = 54;
pub(super) const HEADER_RAW_VALUES_OFFSET: usize = 58;
pub(super) const HEADER_BLOB_REFS_OFFSET: usize = 62;
pub(super) const HEADER_BODY_LEN_OFFSET: usize = 66;

pub(super) const USER_META_NONE: u8 = 0;
pub(super) const USER_META_FIXED: u8 = 1;
pub(super) const USER_META_OFFSETS16: u8 = 2;
pub(super) const USER_META_OFFSETS32: u8 = 3;

const ROW_TAG_KIND_MASK: u8 = 0b0000_0011;
pub(super) const ROW_TAG_HAS_OLD_VERSION: u8 = 1 << 2;
const ROW_TAG_KNOWN_BITS: u8 = ROW_TAG_KIND_MASK | ROW_TAG_HAS_OLD_VERSION;

const COLUMN_STATE_MASK: u8 = 0b0000_0011;
const COLUMN_VALUE_MASK: u8 = 0b0001_1100;
pub(super) const COLUMN_VALUE_SHIFT: u8 = 2;
pub(super) const COLUMN_INLINE_VALUE: u8 = 1 << 5;
pub(super) const COLUMN_HAS_AUX: u8 = 1 << 6;
const COLUMN_KNOWN_TAG_BITS: u8 =
    COLUMN_STATE_MASK | COLUMN_VALUE_MASK | COLUMN_INLINE_VALUE | COLUMN_HAS_AUX;
// Decoded entries reuse this bit after discarding the wire-only flags. Keep
// malformed FixedWidth payload errors lazy without retaining a second length.
const COLUMN_INVALID_FIXED_WIDTH_PAYLOAD: u8 = 1 << 5;

pub(super) fn append_row_rank_checkpoint(output: &mut Vec<u8>, ranks: [u32; 3]) {
    for rank in ranks {
        output.extend_from_slice(&rank.to_le_bytes());
    }
}

pub(super) fn append_column_rank_checkpoint(output: &mut Vec<u8>, rank: u32) {
    output.extend_from_slice(&rank.to_le_bytes());
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum RecordKind {
    RawValue = 0,
    RowV2Columns = 1,
    Tombstone = 2,
    BlobRef = 3,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum BlockMode {
    Raw = 0,
    // The previous Split body stored its table-run count at this offset.
    Hybrid = 4,
}

impl BlockMode {
    fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Raw),
            4 => Some(Self::Hybrid),
            _ => None,
        }
    }
}

impl RecordKind {
    fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::RawValue),
            1 => Some(Self::RowV2Columns),
            2 => Some(Self::Tombstone),
            3 => Some(Self::BlobRef),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum RowV2CellState {
    Absent = 0,
    Null = 1,
    Value = 2,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum RowV2ColumnStateEncoding {
    AllValue = 0,
    AllNull = 1,
    Bitmaps = 2,
}

impl RowV2ColumnStateEncoding {
    fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::AllValue),
            1 => Some(Self::AllNull),
            2 => Some(Self::Bitmaps),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum RowV2ColumnValueEncoding {
    NoValues = 0,
    FixedWidth = 1,
    Constant = 4,
    Dictionary = 5,
    // Cumulative value ends in byte planes. Tags 2 and 3 belonged to the
    // removed length/checkpoint encoding and must not be reinterpreted.
    Offset16 = 6,
    Offset32 = 7,
}

impl RowV2ColumnValueEncoding {
    fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::NoValues),
            1 => Some(Self::FixedWidth),
            4 => Some(Self::Constant),
            5 => Some(Self::Dictionary),
            6 => Some(Self::Offset16),
            7 => Some(Self::Offset32),
            _ => None,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Section {
    start: usize,
    end: usize,
}

impl Section {
    fn new(start: usize, end: usize) -> Self {
        Self { start, end }
    }

    fn len(self) -> usize {
        self.end - self.start
    }

    fn get(self, body: &[u8]) -> &[u8] {
        &body[self.start..self.end]
    }
}

fn invalid(reason: impl Into<String>) -> Error {
    Error::Other(format!("invalid SplitColumnsBlock: {}", reason.into()))
}

// Use this factory with `ok_or_else` on read hot paths. Eager `ok_or` leaves
// table::Error construction and destructor calls on successful reads in the
// release build, even though InvalidFileSize itself owns no allocation.
fn invalid_file_size() -> Error {
    Error::InvalidFileSize
}

fn valid_width(width: usize, choices: &[usize]) -> bool {
    choices.contains(&width)
}

// The high bit distinguishes packed IDs from the removed byte-width dictionary
// layout. The low bits hold 0 for equal-width entries, or 2/4 for offsets.
pub(super) const DICTIONARY_LAYOUT_FLAG: u8 = 0x80;
pub(super) const DICTIONARY_HEADER_LEN: usize = 3;

/// Number of bits needed for a zero-based ID in a representable dictionary.
pub(super) fn dictionary_id_bits(dictionary_count: usize) -> Option<usize> {
    if dictionary_count == 0 || dictionary_count > u16::MAX as usize {
        return None;
    }
    Some((usize::BITS - (dictionary_count - 1).leading_zeros()) as usize)
}

/// Packed IDs contain only non-NULL values, in their original row order.
pub(super) fn dictionary_ids_len(value_count: usize, dictionary_count: usize) -> Option<usize> {
    Some(
        value_count
            .checked_mul(dictionary_id_bits(dictionary_count)?)?
            .div_ceil(8),
    )
}

pub(super) fn packed_width(max_value: u64, choices: &[usize]) -> usize {
    choices
        .iter()
        .copied()
        .find(|width| match width {
            1 => max_value <= u8::MAX as u64,
            2 => max_value <= u16::MAX as u64,
            4 => max_value <= u32::MAX as u64,
            8 => true,
            _ => false,
        })
        .expect("width choices must contain a sufficient representation")
}

pub(super) fn put_packed(output: &mut Vec<u8>, value: u64, width: usize) {
    match width {
        1 => output.push(value as u8),
        2 => output.extend_from_slice(&(value as u16).to_le_bytes()),
        4 => output.extend_from_slice(&(value as u32).to_le_bytes()),
        8 => output.extend_from_slice(&value.to_le_bytes()),
        _ => unreachable!(),
    }
}

fn read_packed_at(bytes: &[u8], index: usize, width: usize) -> Result<u64> {
    let start = index.checked_mul(width).ok_or_else(invalid_file_size)?;
    let end = start.checked_add(width).ok_or_else(invalid_file_size)?;
    let value = match width {
        1 => u64::from(*bytes.get(start).ok_or_else(invalid_file_size)?),
        2 => u64::from(LittleEndian::read_u16(
            bytes.get(start..end).ok_or_else(invalid_file_size)?,
        )),
        4 => u64::from(LittleEndian::read_u32(
            bytes.get(start..end).ok_or_else(invalid_file_size)?,
        )),
        8 => LittleEndian::read_u64(bytes.get(start..end).ok_or_else(invalid_file_size)?),
        _ => return Err(invalid("unsupported packed integer width")),
    };
    Ok(value)
}

fn read_byte_plane_packed_at(
    bytes: &[u8],
    index: usize,
    count: usize,
    width: usize,
) -> Result<u64> {
    if index >= count || !matches!(width, 1 | 2 | 4 | 8) {
        return Err(Error::InvalidFileSize);
    }
    let expected_len = count.checked_mul(width).ok_or_else(invalid_file_size)?;
    if bytes.len() != expected_len {
        return Err(Error::InvalidFileSize);
    }
    // The exact extent check above makes every plane index valid. Keep the
    // row-navigation hot path branch-bounded instead of repeating checked
    // arithmetic once per byte plane.
    Ok(match width {
        1 => u64::from(bytes[index]),
        2 => u64::from(bytes[index]) | (u64::from(bytes[count + index]) << 8),
        4 => {
            u64::from(bytes[index])
                | (u64::from(bytes[count + index]) << 8)
                | (u64::from(bytes[2 * count + index]) << 16)
                | (u64::from(bytes[3 * count + index]) << 24)
        }
        8 => {
            u64::from(bytes[index])
                | (u64::from(bytes[count + index]) << 8)
                | (u64::from(bytes[2 * count + index]) << 16)
                | (u64::from(bytes[3 * count + index]) << 24)
                | (u64::from(bytes[4 * count + index]) << 32)
                | (u64::from(bytes[5 * count + index]) << 40)
                | (u64::from(bytes[6 * count + index]) << 48)
                | (u64::from(bytes[7 * count + index]) << 56)
        }
        _ => unreachable!("packed width was validated above"),
    })
}

/// Reads a cumulative column-value end and validates the selected value range.
fn read_column_value_end(
    offsets: &[u8],
    rank: usize,
    count: usize,
    width: usize,
    start: usize,
    payload_len: usize,
) -> Result<usize> {
    let end = usize::try_from(read_byte_plane_packed_at(offsets, rank, count, width)?)
        .map_err(|_| Error::InvalidFileSize)?;
    if start > end || end > payload_len {
        return Err(invalid("column offset range is invalid"));
    }
    Ok(end)
}

/// Reads one logical value range. The stream stores lengths except at every
/// 64th word, which is the cumulative end of that stride. A lookup reads at
/// most one prior checkpoint, 63 lengths, and the selected checkpoint (65
/// words).
fn read_end_range(
    bytes: &[u8],
    index: usize,
    count: usize,
    width: usize,
    checkpoint_stride: usize,
) -> Result<(usize, usize)> {
    if index >= count || !matches!(width, 2 | 4) {
        return Err(Error::InvalidFileSize);
    }
    let expected_len = count.checked_mul(width).ok_or_else(invalid_file_size)?;
    if bytes.len() != expected_len {
        return Err(Error::InvalidFileSize);
    }
    let stride_start = index / checkpoint_stride * checkpoint_stride;
    let mut end = if stride_start == 0 {
        0
    } else {
        let checkpoint = stride_start - 1;
        let mut value = 0u64;
        for plane in 0..width {
            value |= u64::from(bytes[plane * count + checkpoint]) << (plane * 8);
        }
        usize::try_from(value).map_err(|_| Error::InvalidFileSize)?
    };
    let mut preceding_lengths = 0u64;
    for plane in 0..width {
        let plane_start = plane * count + stride_start;
        let plane_end = plane * count + index;
        let plane_sum = bytes[plane_start..plane_end]
            .iter()
            .map(|byte| u64::from(*byte))
            .sum::<u64>();
        // At most 63 four-byte lengths fit comfortably in a u64.
        preceding_lengths += plane_sum << (plane * 8);
    }
    end = end
        .checked_add(usize::try_from(preceding_lengths).map_err(|_| Error::InvalidFileSize)?)
        .ok_or_else(invalid_file_size)?;
    let start = end;
    let mut encoded = 0u64;
    for plane in 0..width {
        encoded |= u64::from(bytes[plane * count + index]) << (plane * 8);
    }
    let encoded = usize::try_from(encoded).map_err(|_| Error::InvalidFileSize)?;
    if (index + 1).is_multiple_of(checkpoint_stride) {
        end = encoded;
        if end < start {
            return Err(invalid("end checkpoint precedes its values"));
        }
    } else {
        end = end.checked_add(encoded).ok_or_else(invalid_file_size)?;
    }
    Ok((start, end))
}

fn checked_u32(bytes: &[u8], offset: usize) -> Result<usize> {
    let end = offset.checked_add(4).ok_or(Error::InvalidFileSize)?;
    usize::try_from(LittleEndian::read_u32(
        bytes.get(offset..end).ok_or(Error::InvalidFileSize)?,
    ))
    .map_err(|_| Error::InvalidFileSize)
}

#[derive(Clone, Copy, Debug)]
pub(super) struct RowEntry {
    pub(super) row: usize,
    pub(super) key_start: usize,
    pub(super) key_end: usize,
    pub(super) version: u64,
    pub(super) meta: u8,
    pub(super) kind: RecordKind,
}

/// Logical metadata for a converted row, independent of its field placement.
#[derive(Clone, Copy, Debug)]
pub(super) struct RowSummary {
    pub(super) logical_len: usize,
    pub(super) present_count: usize,
}

#[derive(Clone, Copy, Debug)]
struct ColumnLayout {
    row_count: usize,
    column_count: usize,
    directory_start: usize,
    directory_end: usize,
    area_start: usize,
    area_end: usize,
}

/// Decoded directory entry; IDs live in a parallel array for binary search.
#[derive(Clone, Copy, Debug)]
#[repr(C)]
struct ColumnDirectoryEntry {
    // Absolute body offset. Bitmap and rank extents follow the block row count.
    state_start: u32,
    // Absolute body offset, including constants stored inside the wire directory.
    value_start: u32,
    // FixedWidth keeps its width here; other encodings keep the payload length.
    // Keeping the width avoids a division for every cell during full-row reads.
    value_len_or_width: u32,
    // Exact count in every state, including the test-only referenced layout.
    value_count: u16,
    // The low two bits encode state; the next three encode values. Bit 5
    // preserves a lazy FixedWidth extent error found while parsing the wire.
    tag: u8,
}

const _: () = assert!(std::mem::size_of::<ColumnDirectoryEntry>() == 16);

impl ColumnDirectoryEntry {
    fn state_encoding(self) -> RowV2ColumnStateEncoding {
        RowV2ColumnStateEncoding::from_wire(self.tag & COLUMN_STATE_MASK)
            .expect("validated column state encoding")
    }

    fn value_encoding(self) -> RowV2ColumnValueEncoding {
        RowV2ColumnValueEncoding::from_wire((self.tag & COLUMN_VALUE_MASK) >> COLUMN_VALUE_SHIFT)
            .expect("validated column value encoding")
    }

    fn value_count(self) -> usize {
        usize::from(self.value_count)
    }

    fn value_len(self) -> usize {
        if self.value_encoding() == RowV2ColumnValueEncoding::FixedWidth {
            // Callers check the cached extent-error bit first. Valid products
            // were checked against the wire payload length during decoding.
            self.value_len_or_width as usize * self.value_count()
        } else {
            self.value_len_or_width as usize
        }
    }
}

/// Immutable lookup data shared by all readers retaining the cached block.
#[derive(Default)]
struct ColumnDirectory {
    ids: Box<[u32]>,
    entries: Box<[ColumnDirectoryEntry]>,
}

#[derive(Clone, Copy, Debug, Default)]
struct ForwardColumnCursor {
    // Number of value cells before the reusable row.
    rank: usize,
    // Cumulative payload end before `rank` for Offset16/Offset32 columns.
    variable_end: usize,
}

/// Scratch space for one block's row decoding. Replacing the block requires
/// invalidating both the current row and the forward column cache.
#[derive(Default)]
pub(super) struct RowV2MaterializationBuffer {
    value: Vec<u8>,
    // Only bytes encoded for the current row are readable. A prepared row's
    // logical length lives in its layout; `value` can still hold an older row.
    value_len: usize,
    state: RowMaterializationState,
    cells: Vec<MaterializedCell>,
    // Forward cursors remain eligible only for the next row committed by a
    // successful preparation. `reusable_row` is the exact eligibility
    // boundary, including when navigation skips a row without reading it.
    cached_layout: Option<ColumnLayout>,
    column_cursors: Vec<ForwardColumnCursor>,
    pending_column_cursors: Vec<ForwardColumnCursor>,
    reusable_row: Option<usize>,
    // End of the last prepared row record. It is usable only when
    // `reusable_row` matches the requested row.
    row_record_end: Option<usize>,
    #[cfg(test)]
    preparations: usize,
    #[cfg(test)]
    encodings: usize,
}

#[derive(Default)]
enum RowMaterializationState {
    #[default]
    Empty,
    Prepared {
        row: usize,
        layout: RowV2Layout,
    },
    Materialized {
        row: usize,
        layout: RowV2Layout,
    },
}

impl RowV2MaterializationBuffer {
    pub(super) fn value(&self) -> &[u8] {
        &self.value[..self.value_len]
    }

    /// Returns whether the current row has encoded bytes in the output buffer.
    pub(super) fn is_materialized(&self) -> bool {
        matches!(self.state, RowMaterializationState::Materialized { .. })
    }

    /// Discards the current row while retaining allocations and forward
    /// cursors.
    pub(super) fn clear_current_row(&mut self) {
        self.state = RowMaterializationState::Empty;
        self.value_len = 0;
    }

    #[cfg(test)]
    /// Returns successful row preparations and encodings, including direct
    /// gets.
    pub(super) fn work_counts(&self) -> (usize, usize) {
        (self.preparations, self.encodings)
    }

    pub(super) fn invalidate_column_cache(&mut self) {
        self.clear_current_row();
        self.cached_layout = None;
        self.column_cursors.clear();
        self.pending_column_cursors.clear();
        self.reusable_row = None;
        self.row_record_end = None;
    }

    fn prepared_layout_for(&self, row: usize) -> Option<RowV2Layout> {
        match self.state {
            RowMaterializationState::Prepared {
                row: prepared_row,
                layout,
            }
            | RowMaterializationState::Materialized {
                row: prepared_row,
                layout,
            } if prepared_row == row => Some(layout),
            _ => None,
        }
    }

    fn reusable_layout_for(&self, row: usize) -> Option<ColumnLayout> {
        if self.reusable_row != Some(row) {
            return None;
        }
        let layout = self.cached_layout?;
        (row < layout.row_count).then_some(layout)
    }

    fn commit_column_cache(&mut self, layout: ColumnLayout) -> Result<()> {
        if self.pending_column_cursors.len() != layout.column_count {
            return Err(Error::InvalidFileSize);
        }
        std::mem::swap(&mut self.column_cursors, &mut self.pending_column_cursors);
        self.pending_column_cursors.clear();
        self.cached_layout = Some(layout);
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
struct RowV2Layout {
    non_null_count: usize,
    null_count: usize,
    encoded_len: usize,
    is_big: bool,
}

#[derive(Default)]
struct RowV2LayoutBuilder {
    non_null_count: usize,
    null_count: usize,
    value_bytes: usize,
    max_column_id: u32,
}

impl RowV2LayoutBuilder {
    fn add(&mut self, cell: MaterializedCell) -> Result<()> {
        match cell.state {
            RowV2CellState::Absent => {
                return Err(invalid("materialized cell is absent"));
            }
            RowV2CellState::Null => {
                self.null_count = self
                    .null_count
                    .checked_add(1)
                    .ok_or_else(invalid_file_size)?;
            }
            RowV2CellState::Value => {
                self.non_null_count = self
                    .non_null_count
                    .checked_add(1)
                    .ok_or_else(invalid_file_size)?;
                self.value_bytes = self
                    .value_bytes
                    .checked_add(cell.value.len()?)
                    .ok_or_else(invalid_file_size)?;
            }
        }
        self.max_column_id = cell.id;
        Ok(())
    }

    fn finish(self) -> Result<RowV2Layout> {
        if self.non_null_count > u16::MAX as usize || self.null_count > u16::MAX as usize {
            return Err(invalid("materialized RowV2 column count exceeds u16"));
        }
        let is_big = self.max_column_id > u8::MAX as u32 || self.value_bytes > u16::MAX as usize;
        let id_width = if is_big { 4 } else { 1 };
        let offset_width = if is_big { 4 } else { 2 };
        let id_count = self.non_null_count + self.null_count;
        let id_bytes = id_count * id_width;
        let offset_bytes = self.non_null_count * offset_width;
        let encoded_len = ROW_V2_HEADER_LEN
            .checked_add(id_bytes)
            .and_then(|len| len.checked_add(offset_bytes))
            .and_then(|len| len.checked_add(self.value_bytes))
            .ok_or_else(invalid_file_size)?;
        if encoded_len > MAX_COLUMNIZED_INPUT_BYTES {
            return Err(invalid("materialized RowV2 exceeds the per-row limit"));
        }
        Ok(RowV2Layout {
            non_null_count: self.non_null_count,
            null_count: self.null_count,
            encoded_len,
            is_big,
        })
    }
}

#[derive(Clone, Copy, Debug)]
struct MaterializedCell {
    id: u32,
    state: RowV2CellState,
    value: MaterializedValue,
}

/// Decodes row-owned cells in ID order without collecting an intermediate row.
#[derive(Default)]
struct SparseRowCursor<'a> {
    record: &'a [u8],
    body_start: usize,
    cursor: usize,
    remaining: usize,
    previous_id: u32,
}

impl<'a> SparseRowCursor<'a> {
    fn new(record: &'a [u8], body_start: usize) -> Result<Self> {
        let mut cursor = 0;
        let remaining = decode_var_u32(record, &mut cursor)? as usize;
        if remaining > 2 * u16::MAX as usize {
            return Err(invalid("row record cell count is out of range"));
        }
        Ok(Self {
            record,
            body_start,
            cursor,
            remaining,
            previous_id: 0,
        })
    }

    // Keep the per-cell descriptor return inside the materialization loop.
    #[inline(always)]
    fn next_cell(&mut self) -> Result<Option<MaterializedCell>> {
        if self.remaining == 0 {
            if self.cursor != self.record.len() {
                return Err(invalid("row record has trailing bytes"));
            }
            return Ok(None);
        }
        let tag = decode_var_u64(self.record, &mut self.cursor)?;
        let delta =
            u32::try_from(tag >> 1).map_err(|_| invalid("row record column ID delta overflows"))?;
        if delta == 0 {
            return Err(invalid("row record column ID delta is zero"));
        }
        let id = self
            .previous_id
            .checked_add(delta)
            .ok_or_else(|| invalid("row record column ID overflows"))?;
        let (state, value) = if tag & 1 != 0 {
            (RowV2CellState::Null, MaterializedValue::None)
        } else {
            let len = decode_var_u32(self.record, &mut self.cursor)? as usize;
            let end = self.cursor.checked_add(len).ok_or_else(invalid_file_size)?;
            if end > self.record.len() {
                return Err(invalid("row record cell value is truncated"));
            }
            let start = self.body_start + self.cursor;
            self.cursor = end;
            (
                RowV2CellState::Value,
                MaterializedValue::Contiguous {
                    start,
                    end: start + len,
                },
            )
        };
        self.remaining -= 1;
        self.previous_id = id;
        Ok(Some(MaterializedCell { id, state, value }))
    }
}

struct RowV2OutputWriter<'a> {
    output: &'a mut [u8],
    id_width: usize,
    offset_width: usize,
    value_id_cursor: usize,
    value_ids_end: usize,
    null_id_cursor: usize,
    null_ids_end: usize,
    offset_cursor: usize,
    offsets_end: usize,
    value_cursor: usize,
    values_start: usize,
}

impl<'a> RowV2OutputWriter<'a> {
    fn new(layout: RowV2Layout, output: &'a mut [u8]) -> Result<Self> {
        if output.len() != layout.encoded_len {
            return Err(Error::InvalidFileSize);
        }
        let id_width = if layout.is_big { 4 } else { 1 };
        let offset_width = if layout.is_big { 4 } else { 2 };
        output[0] = ROW_V2_VERSION;
        output[1] = u8::from(layout.is_big);
        LittleEndian::write_u16(&mut output[2..4], layout.non_null_count as u16);
        LittleEndian::write_u16(&mut output[4..6], layout.null_count as u16);
        let value_id_cursor = ROW_V2_HEADER_LEN;
        // The completed layout bounds all sections by the per-row size limit.
        let null_id_cursor = value_id_cursor + layout.non_null_count * id_width;
        let offset_cursor = null_id_cursor + layout.null_count * id_width;
        let value_cursor = offset_cursor + layout.non_null_count * offset_width;
        Ok(Self {
            output,
            id_width,
            offset_width,
            value_id_cursor,
            value_ids_end: null_id_cursor,
            null_id_cursor,
            null_ids_end: offset_cursor,
            offset_cursor,
            offsets_end: value_cursor,
            value_cursor,
            values_start: value_cursor,
        })
    }

    fn write_cell(&mut self, cell: MaterializedCell, body: &[u8]) -> Result<()> {
        if cell.state == RowV2CellState::Absent {
            return Err(invalid("materialized cell is absent"));
        }
        if cell.state == RowV2CellState::Null {
            write_width(self.output, self.null_id_cursor, cell.id, self.id_width)?;
            self.null_id_cursor += self.id_width;
            return Ok(());
        }
        let value_len = cell.value.len()?;
        write_width(self.output, self.value_id_cursor, cell.id, self.id_width)?;
        self.value_id_cursor += self.id_width;
        let value_start = self.value_cursor;
        self.value_cursor += value_len;
        write_width(
            self.output,
            self.offset_cursor,
            u32::try_from(self.value_cursor - self.values_start)
                .map_err(|_| Error::InvalidFileSize)?,
            self.offset_width,
        )?;
        self.offset_cursor += self.offset_width;
        let target = self
            .output
            .get_mut(value_start..self.value_cursor)
            .ok_or_else(invalid_file_size)?;
        match cell.value {
            MaterializedValue::None => Err(invalid("value cell has no materialized value")),
            MaterializedValue::Contiguous { start, end } => {
                target.copy_from_slice(body.get(start..end).ok_or_else(invalid_file_size)?);
                Ok(())
            }
            MaterializedValue::BytePlane {
                start,
                rank,
                count,
                width,
            } => {
                if rank >= count || target.len() != width {
                    return Err(Error::InvalidFileSize);
                }
                let len = count * width;
                let bytes = body.get(start..start + len).ok_or_else(invalid_file_size)?;
                for (byte, plane) in target.iter_mut().zip(bytes.chunks_exact(count)) {
                    *byte = plane[rank];
                }
                Ok(())
            }
        }
    }

    fn finish(self) -> Result<()> {
        if self.value_id_cursor != self.value_ids_end
            || self.null_id_cursor != self.null_ids_end
            || self.offset_cursor != self.offsets_end
            || self.value_cursor != self.output.len()
        {
            return Err(invalid("materialized RowV2 does not consume output"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug)]
enum MaterializedValue {
    None,
    Contiguous {
        start: usize,
        end: usize,
    },
    BytePlane {
        start: usize,
        rank: usize,
        count: usize,
        width: usize,
    },
}

impl MaterializedValue {
    fn len(self) -> Result<usize> {
        match self {
            Self::None => Ok(0),
            Self::Contiguous { start, end } => end.checked_sub(start).ok_or_else(invalid_file_size),
            Self::BytePlane { width, .. } => Ok(width),
        }
    }
}

/// A structurally checked SplitColumnsBlock body with a decoded directory.
///
/// This view is immutable and contains no iterator cursor or materialization
/// state, so the block cache and multiple iterators can share it through
/// `Arc`. Field payloads are checked when accessed. Mutable navigation remains
/// owned by `SplitColumnsBlockIterator`.
pub(super) struct SplitColumnsBlockView {
    body: Bytes,
    column_directory: ColumnDirectory,
    #[cfg(test)]
    read_counts: SplitReadCounts,
    row_count: usize,
    mode: BlockMode,
    mode_parameter: usize,
    hybrid_row_area_len: usize,
    flags: u16,
    key_end_width: usize,
    version_width: usize,
    raw_value_offset_width: usize,
    row_value_len_width: usize,
    row_present_count_width: usize,
    raw_value_count: usize,
    user_meta_mode: u8,
    version_base: u64,
    common_prefix: Section,
    key_ends: Section,
    version_deltas: Section,
    raw_value_offsets: Section,
    row_tags: Section,
    row_value_lengths: Section,
    row_present_counts: Section,
    rank_checkpoints: Section,
    mode_section_1: Section,
    mode_section_2: Section,
    key_suffixes: Section,
    old_versions: Section,
    user_metas: Section,
    raw_values: Section,
    blob_refs: Section,
}

impl std::fmt::Debug for SplitColumnsBlockView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SplitColumnsBlockView")
            .field("row_count", &self.row_count)
            .field("mode", &self.mode)
            .field("flags", &self.flags)
            .finish()
    }
}

impl SplitColumnsBlockView {
    pub(super) fn open(body: Bytes) -> Result<Self> {
        let data = body.chunk();
        if data.len() < HEADER_LEN {
            return Err(Error::InvalidFileSize);
        }
        if &data[HEADER_MAGIC_OFFSET..HEADER_MAGIC_OFFSET + SPLIT_COLUMNS_BLOCK_MAGIC.len()]
            != SPLIT_COLUMNS_BLOCK_MAGIC
        {
            return Err(invalid("unexpected body magic"));
        }
        let flags = LittleEndian::read_u16(&data[HEADER_FLAGS_OFFSET..]);
        if flags & !KNOWN_FLAGS != 0 {
            return Err(invalid("unknown header flags"));
        }
        let row_count = checked_u32(data, HEADER_ROW_COUNT_OFFSET)?;
        let mode = BlockMode::from_wire(data[HEADER_BLOCK_MODE_OFFSET])
            .ok_or_else(|| invalid("unknown block mode"))?;
        if data[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET + 1..HEADER_COMMON_PREFIX_LEN_OFFSET]
            .iter()
            .any(|byte| *byte != 0)
        {
            return Err(invalid("reserved header bytes are not zero"));
        }
        let mode_parameter = checked_u32(data, HEADER_MODE_PARAMETER_OFFSET)?;
        if row_count == 0
            || row_count > i32::MAX as usize
            || (mode == BlockMode::Hybrid && row_count > u16::MAX as usize)
        {
            return Err(invalid("row count is out of range"));
        }
        let common_prefix_len = checked_u32(data, HEADER_COMMON_PREFIX_LEN_OFFSET)?;
        let key_end_width = usize::from(data[HEADER_KEY_END_WIDTH_OFFSET]);
        let version_width = usize::from(data[HEADER_VERSION_WIDTH_OFFSET]);
        // Raw extents and logical RowV2 lengths have independent streams.
        let raw_value_offset_width = usize::from(data[HEADER_RAW_VALUE_OFFSET_WIDTH_OFFSET]);
        let row_value_len_width = usize::from(data[HEADER_ROW_VALUE_LEN_WIDTH_OFFSET]);
        let row_present_count_width = usize::from(data[HEADER_ROW_PRESENT_COUNT_WIDTH_OFFSET]);
        let has_row_summaries = flags & HAS_ROW_SUMMARIES_FLAG != 0;
        if has_row_summaries != (mode == BlockMode::Hybrid)
            || if has_row_summaries {
                !valid_width(row_value_len_width, &[1, 2, 4])
                    || !valid_width(row_present_count_width, &[1, 2, 4])
            } else {
                row_value_len_width != 0 || row_present_count_width != 0
            }
        {
            return Err(invalid(
                "row summary flags, widths, and block mode disagree",
            ));
        }
        let user_meta_mode = data[HEADER_USER_META_MODE_OFFSET];
        if !valid_width(key_end_width, &[2, 4])
            || !valid_width(version_width, &[1, 2, 4, 8])
            || !valid_width(raw_value_offset_width, &[2, 4])
            || !matches!(
                user_meta_mode,
                USER_META_NONE | USER_META_FIXED | USER_META_OFFSETS16 | USER_META_OFFSETS32
            )
        {
            return Err(invalid("invalid row stream width or user metadata mode"));
        }
        let version_base = LittleEndian::read_u64(&data[HEADER_VERSION_BASE_OFFSET..]);
        let offsets = [
            checked_u32(data, HEADER_ROW_AREA_OFFSET)?,
            checked_u32(data, HEADER_MODE_SECTION_1_OFFSET)?,
            checked_u32(data, HEADER_MODE_SECTION_2_OFFSET)?,
            checked_u32(data, HEADER_KEY_SUFFIXES_OFFSET)?,
            checked_u32(data, HEADER_OLD_VERSIONS_OFFSET)?,
            checked_u32(data, HEADER_USER_METAS_OFFSET)?,
            checked_u32(data, HEADER_RAW_VALUES_OFFSET)?,
            checked_u32(data, HEADER_BLOB_REFS_OFFSET)?,
            checked_u32(data, HEADER_BODY_LEN_OFFSET)?,
        ];
        if offsets[8] != data.len()
            || offsets.iter().any(|offset| *offset > data.len())
            || offsets.windows(2).any(|pair| pair[0] > pair[1])
        {
            return Err(invalid("section offsets are invalid"));
        }
        let expected_row_area = HEADER_LEN
            .checked_add(common_prefix_len)
            .ok_or(Error::InvalidFileSize)?;
        if offsets[0] != expected_row_area {
            return Err(invalid("row area does not follow the common prefix"));
        }
        // One checkpoint describes the beginning of each stride containing a
        // real row. No reader asks for ranks at the row-count boundary.
        let rank_count = row_count.div_ceil(RANK_CHECKPOINT_STRIDE);
        let key_ends_len = row_count
            .checked_mul(key_end_width)
            .ok_or(Error::InvalidFileSize)?;
        let versions_len = row_count
            .checked_mul(version_width)
            .ok_or(Error::InvalidFileSize)?;
        let tags_len = row_count;
        let row_value_lengths_len = row_count
            .checked_mul(row_value_len_width)
            .ok_or(Error::InvalidFileSize)?;
        let row_present_counts_len = row_count
            .checked_mul(row_present_count_width)
            .ok_or(Error::InvalidFileSize)?;
        // Tags precede the sparse raw-length stream so its extent can be
        // determined without another header field.
        let tags_start = offsets[0]
            .checked_add(key_ends_len)
            .and_then(|offset| offset.checked_add(versions_len))
            .ok_or(Error::InvalidFileSize)?;
        let tags_end = tags_start
            .checked_add(tags_len)
            .ok_or(Error::InvalidFileSize)?;
        let tags = data
            .get(tags_start..tags_end)
            .ok_or(Error::InvalidFileSize)?;
        let mut raw_value_count: usize = 0;
        let mut columnized_count: usize = 0;
        for tag in tags {
            match *tag & ROW_TAG_KIND_MASK {
                kind if kind == RecordKind::RawValue as u8 => raw_value_count += 1,
                kind if kind == RecordKind::RowV2Columns as u8 => columnized_count += 1,
                _ => {}
            }
        }
        let raw_value_offsets_len = raw_value_count
            .checked_mul(raw_value_offset_width)
            .ok_or(Error::InvalidFileSize)?;
        let ranks_len = rank_count
            .checked_mul(ROW_RANK_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let row_area_len = key_ends_len
            .checked_add(versions_len)
            .and_then(|len| len.checked_add(tags_len))
            .and_then(|len| len.checked_add(row_value_lengths_len))
            .and_then(|len| len.checked_add(row_present_counts_len))
            .and_then(|len| len.checked_add(raw_value_offsets_len))
            .and_then(|len| len.checked_add(ranks_len))
            .ok_or(Error::InvalidFileSize)?;
        if offsets[1]
            != offsets[0]
                .checked_add(row_area_len)
                .ok_or(Error::InvalidFileSize)?
        {
            return Err(invalid("row area has an invalid length"));
        }
        let user_meta_present = flags & HAS_USER_METAS_FLAG != 0;
        let user_meta_has_arena = offsets[5] != offsets[6];
        if user_meta_present != (user_meta_mode != USER_META_NONE)
            || user_meta_has_arena != (user_meta_mode != USER_META_NONE)
        {
            return Err(invalid("user metadata flag and mode disagree"));
        }
        if (flags & HAS_OLD_VERSIONS_FLAG == 0) != (offsets[4] == offsets[5]) {
            return Err(invalid("old-version flag and arena disagree"));
        }
        if (flags & HAS_BLOB_REFS_FLAG == 0) != (offsets[7] == offsets[8]) {
            return Err(invalid("BlobRef flag and arena disagree"));
        }
        let mode_has_sections = offsets[1] != offsets[2] || offsets[2] != offsets[3];
        if mode_has_sections != (flags & HAS_COLUMNS_FLAG != 0) {
            return Err(invalid("column flag and directory/area disagree"));
        }
        let mode_section_1_len = offsets[2] - offsets[1];
        let mode_section_2_len = offsets[3] - offsets[2];
        let mut hybrid_row_area_len = 0;
        match mode {
            BlockMode::Raw => {
                if mode_parameter != 0 || mode_has_sections {
                    return Err(invalid("Raw block has a column area"));
                }
                if columnized_count != 0 {
                    return Err(invalid("Raw block contains a columnized row"));
                }
            }
            BlockMode::Hybrid => {
                let row_end_width = mode_parameter & 0xff;
                let column_count = (mode_parameter & !(HYBRID_REFERENCED_FLAG as usize)) >> 8;
                let referenced = mode_parameter & HYBRID_REFERENCED_FLAG as usize != 0;
                let row_ends_len = row_count
                    .checked_mul(row_end_width)
                    .ok_or(Error::InvalidFileSize)?;
                if !matches!(row_end_width, 0 | 2 | 4)
                    || (column_count == 0 && row_end_width == 0)
                    || (referenced && (column_count == 0 || row_end_width == 0))
                    || column_count > u16::MAX as usize
                    || column_count > mode_section_1_len.saturating_sub(row_ends_len) / 3
                    || columnized_count == 0
                    || flags & HAS_COLUMNS_FLAG == 0
                    || row_ends_len > mode_section_1_len
                    || (column_count == 0 && row_ends_len != mode_section_1_len)
                {
                    return Err(invalid("Hybrid row ends or column directory are invalid"));
                }
                if row_end_width != 0 {
                    let (_, final_end) = read_end_range(
                        &data[offsets[1]..offsets[1] + row_ends_len],
                        row_count - 1,
                        row_count,
                        row_end_width,
                        VALUE_END_CHECKPOINT_STRIDE,
                    )?;
                    if final_end > mode_section_2_len
                        || (column_count == 0 && final_end != mode_section_2_len)
                    {
                        return Err(invalid("Hybrid row area has unowned or out-of-range bytes"));
                    }
                    hybrid_row_area_len = final_end;
                }
            }
        }
        if offsets[8]
            .checked_sub(offsets[7])
            .ok_or(Error::InvalidFileSize)?
            % BLOB_REF_WIRE_LEN
            != 0
        {
            return Err(invalid("BlobRef arena has an invalid length"));
        }
        if offsets[5]
            .checked_sub(offsets[4])
            .ok_or(Error::InvalidFileSize)?
            % VALUE_VERSION_LEN
            != 0
        {
            return Err(invalid("old-version arena has an invalid length"));
        }
        if user_meta_mode == USER_META_FIXED {
            let user_len = offsets[6]
                .checked_sub(offsets[5])
                .ok_or(Error::InvalidFileSize)?;
            if user_len == 0 || user_len % row_count != 0 || user_len / row_count > u8::MAX as usize
            {
                return Err(invalid("fixed user metadata arena is invalid"));
            }
        } else if matches!(user_meta_mode, USER_META_OFFSETS16 | USER_META_OFFSETS32) {
            let user_len = offsets[6]
                .checked_sub(offsets[5])
                .ok_or(Error::InvalidFileSize)?;
            let offset_width = if user_meta_mode == USER_META_OFFSETS16 {
                2
            } else {
                4
            };
            let offsets_len = row_count
                .checked_mul(offset_width)
                .ok_or(Error::InvalidFileSize)?;
            if user_len < offsets_len {
                return Err(invalid("user metadata offsets are truncated"));
            }
            let offset_end = offsets[5]
                .checked_add(offsets_len)
                .ok_or(Error::InvalidFileSize)?;
            let offset_bytes = data
                .get(offsets[5]..offset_end)
                .ok_or(Error::InvalidFileSize)?;
            // The final offset proves that the payload arena is fully owned.
            // Each selected row validates its adjacent offset pair lazily.
            let final_offset = read_packed_at(offset_bytes, row_count - 1, offset_width)? as usize;
            if final_offset
                != user_len
                    .checked_sub(offsets_len)
                    .ok_or(Error::InvalidFileSize)?
            {
                return Err(invalid("user metadata payload has unowned bytes"));
            }
        }
        let key_ends = Section::new(
            offsets[0],
            offsets[0]
                .checked_add(key_ends_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let version_deltas = Section::new(
            key_ends.end,
            key_ends
                .end
                .checked_add(versions_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let row_tags = Section::new(
            version_deltas.end,
            version_deltas
                .end
                .checked_add(tags_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let row_value_lengths = Section::new(
            row_tags.end,
            row_tags
                .end
                .checked_add(row_value_lengths_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let row_present_counts = Section::new(
            row_value_lengths.end,
            row_value_lengths
                .end
                .checked_add(row_present_counts_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let raw_value_offsets = Section::new(
            row_present_counts.end,
            row_present_counts
                .end
                .checked_add(raw_value_offsets_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let rank_checkpoints = Section::new(raw_value_offsets.end, offsets[1]);
        let mut view = Self {
            body,
            column_directory: ColumnDirectory::default(),
            #[cfg(test)]
            read_counts: SplitReadCounts::default(),
            row_count,
            mode,
            mode_parameter,
            hybrid_row_area_len,
            flags,
            key_end_width,
            version_width,
            raw_value_offset_width,
            row_value_len_width,
            row_present_count_width,
            raw_value_count,
            user_meta_mode,
            version_base,
            common_prefix: Section::new(HEADER_LEN, expected_row_area),
            key_ends,
            version_deltas,
            raw_value_offsets,
            row_tags,
            row_value_lengths,
            row_present_counts,
            rank_checkpoints,
            mode_section_1: Section::new(offsets[1], offsets[2]),
            mode_section_2: Section::new(offsets[2], offsets[3]),
            key_suffixes: Section::new(offsets[3], offsets[4]),
            old_versions: Section::new(offsets[4], offsets[5]),
            user_metas: Section::new(offsets[5], offsets[6]),
            raw_values: Section::new(offsets[6], offsets[7]),
            blob_refs: Section::new(offsets[7], offsets[8]),
        };
        view.validate_rank_checkpoint_extents()?;
        view.validate_raw_value_extents()?;
        if has_row_summaries {
            for (row, tag) in view.row_tags.get(view.body()).iter().enumerate() {
                if tag & ROW_TAG_KIND_MASK != RecordKind::RowV2Columns as u8
                    && (read_byte_plane_packed_at(
                        view.row_value_lengths.get(view.body()),
                        row,
                        row_count,
                        row_value_len_width,
                    )? != 0
                        || read_byte_plane_packed_at(
                            view.row_present_counts.get(view.body()),
                            row,
                            row_count,
                            row_present_count_width,
                        )? != 0)
                {
                    return Err(invalid("non-columnized row has a row summary"));
                }
            }
        }
        view.column_directory = view.decode_column_directory()?;
        Ok(view)
    }

    fn body(&self) -> &[u8] {
        self.body.chunk()
    }

    fn hybrid_column_count(&self) -> usize {
        (self.mode_parameter & !(HYBRID_REFERENCED_FLAG as usize)) >> 8
    }

    fn hybrid_row_end_width(&self) -> usize {
        self.mode_parameter & 0xff
    }

    fn has_implicit_columns(&self) -> bool {
        self.mode == BlockMode::Hybrid
            && self.hybrid_column_count() != 0
            && !self.is_referenced_layout()
    }

    fn is_referenced_layout(&self) -> bool {
        self.mode == BlockMode::Hybrid && self.mode_parameter & HYBRID_REFERENCED_FLAG as usize != 0
    }

    fn has_row_records(&self) -> bool {
        self.mode == BlockMode::Hybrid && self.hybrid_row_end_width() != 0
    }

    /// Returns the encoded body size retained by this parsed view.
    pub(super) fn body_len(&self) -> usize {
        self.body.len()
    }

    /// Returns the heap size of the immutable directory arrays.
    pub(super) fn column_directory_memory_usage(&self) -> usize {
        std::mem::size_of_val(&*self.column_directory.entries)
            + std::mem::size_of_val(&*self.column_directory.ids)
    }

    /// Returns whether this row uses the production Hybrid representation.
    /// Raw records and the test-only referenced layout retain byte reads.
    pub(super) fn supports_row_view(&self, entry: RowEntry) -> bool {
        self.mode == BlockMode::Hybrid
            && entry.kind == RecordKind::RowV2Columns
            && !self.is_referenced_layout()
    }

    /// Reads exact payload length and present-field count without decoding
    /// cells.
    pub(super) fn row_summary(&self, entry: RowEntry) -> Result<RowSummary> {
        if self.mode != BlockMode::Hybrid
            || entry.kind != RecordKind::RowV2Columns
            || entry.row >= self.row_count
        {
            return Err(invalid("row summary requires a columnized row"));
        }
        let logical_len = read_byte_plane_packed_at(
            self.row_value_lengths.get(self.body()),
            entry.row,
            self.row_count,
            self.row_value_len_width,
        )? as usize;
        let present_count = read_byte_plane_packed_at(
            self.row_present_counts.get(self.body()),
            entry.row,
            self.row_count,
            self.row_present_count_width,
        )? as usize;
        if !(ROW_V2_HEADER_LEN..=MAX_COLUMNIZED_INPUT_BYTES).contains(&logical_len)
            || present_count > 2 * u16::MAX as usize
            || present_count > logical_len - ROW_V2_HEADER_LEN
        {
            return Err(invalid("row summary is out of range"));
        }
        Ok(RowSummary {
            logical_len,
            present_count,
        })
    }

    /// Clones the encoded body handle without copying its bytes.
    pub(super) fn body_bytes(&self) -> Bytes {
        self.body.clone()
    }

    pub(super) fn row_count(&self) -> usize {
        self.row_count
    }

    #[cfg(test)]
    pub(super) fn block_mode(&self) -> BlockMode {
        self.mode
    }

    pub(super) fn common_prefix(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(self.common_prefix.get(self.body()))
    }

    fn key_range_unchecked(&self, row: usize) -> Result<(usize, usize)> {
        read_end_range(
            self.key_ends.get(self.body()),
            row,
            self.row_count,
            self.key_end_width,
            KEY_END_CHECKPOINT_STRIDE,
        )
    }

    fn key_length_or_checkpoint_at(&self, row: usize) -> Result<usize> {
        usize::try_from(read_byte_plane_packed_at(
            self.key_ends.get(self.body()),
            row,
            self.row_count,
            self.key_end_width,
        )?)
        .map_err(|_| Error::InvalidFileSize)
    }

    fn raw_value_range_at(&self, ordinal: usize) -> Result<(usize, usize)> {
        read_end_range(
            self.raw_value_offsets.get(self.body()),
            ordinal,
            self.raw_value_count,
            self.raw_value_offset_width,
            VALUE_END_CHECKPOINT_STRIDE,
        )
    }

    fn row_tag_at(&self, row: usize) -> Result<u8> {
        self.row_tags
            .get(self.body())
            .get(row)
            .copied()
            .ok_or(Error::InvalidFileSize)
    }

    fn row_rank_checkpoint(&self, checkpoint: usize) -> Result<(usize, usize, usize)> {
        let start = checkpoint
            .checked_mul(ROW_RANK_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let end = start
            .checked_add(ROW_RANK_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let bytes = self
            .rank_checkpoints
            .get(self.body())
            .get(start..end)
            .ok_or(Error::InvalidFileSize)?;
        Ok((
            LittleEndian::read_u32(bytes) as usize,
            LittleEndian::read_u32(&bytes[4..]) as usize,
            LittleEndian::read_u32(&bytes[8..]) as usize,
        ))
    }

    fn ranks_before(&self, row: usize) -> Result<(usize, usize, usize)> {
        if row >= self.row_count {
            return Err(Error::InvalidFileSize);
        }
        let checkpoint = row / RANK_CHECKPOINT_STRIDE;
        let checkpoint_row = checkpoint
            .checked_mul(RANK_CHECKPOINT_STRIDE)
            .ok_or(Error::InvalidFileSize)?;
        // Checkpoint integrity follows the outer block checksum. Random access
        // scans only the selected stride instead of revalidating its preceding
        // stride on every lookup.
        let mut ranks = self.row_rank_checkpoint(checkpoint)?;
        for current in checkpoint_row..row {
            ranks = self.add_row_ranks(ranks, current)?;
        }
        Ok(ranks)
    }

    fn add_row_ranks(
        &self,
        mut ranks: (usize, usize, usize),
        row: usize,
    ) -> Result<(usize, usize, usize)> {
        let tag = self.row_tag_at(row)?;
        if tag & !ROW_TAG_KNOWN_BITS != 0 {
            return Err(invalid("row tag has unknown bits"));
        }
        let kind = RecordKind::from_wire(tag & ROW_TAG_KIND_MASK)
            .ok_or_else(|| invalid("unknown row kind"))?;
        if kind == RecordKind::RawValue {
            ranks.0 = ranks.0.checked_add(1).ok_or(Error::InvalidFileSize)?;
        }
        ranks.1 = ranks
            .1
            .checked_add(usize::from(kind == RecordKind::BlobRef))
            .ok_or(Error::InvalidFileSize)?;
        ranks.2 = ranks
            .2
            .checked_add(usize::from(tag & ROW_TAG_HAS_OLD_VERSION != 0))
            .ok_or(Error::InvalidFileSize)?;
        Ok(ranks)
    }

    fn validate_rank_checkpoint_extents(&self) -> Result<()> {
        if !self
            .rank_checkpoints
            .len()
            .is_multiple_of(ROW_RANK_ENTRY_LEN)
        {
            return Err(invalid("rank checkpoint arena has trailing bytes"));
        }
        let checkpoint_count = self.rank_checkpoints.len() / ROW_RANK_ENTRY_LEN;
        let expected_count = self.row_count.div_ceil(RANK_CHECKPOINT_STRIDE);
        if !self.old_versions.len().is_multiple_of(VALUE_VERSION_LEN) {
            return Err(invalid("old-version arena has trailing bytes"));
        }
        if checkpoint_count != expected_count {
            return Err(invalid("rank checkpoint count is invalid"));
        }
        if self.row_rank_checkpoint(0)? != (0, 0, 0) {
            return Err(invalid("first rank checkpoint is not zero"));
        }
        Ok(())
    }

    fn validate_raw_value_extents(&self) -> Result<()> {
        let raw_values_len = self.raw_values.len();
        if self.raw_value_count == 0 {
            return if raw_values_len == 0 {
                Ok(())
            } else {
                Err(invalid("raw-value arena has unowned bytes"))
            };
        }
        let (_, end) = self.raw_value_range_at(self.raw_value_count - 1)?;
        if end != raw_values_len {
            return Err(invalid("raw-value arena has unowned bytes"));
        }
        Ok(())
    }

    pub(super) fn row_entry(&self, row: usize) -> Result<RowEntry> {
        if row >= self.row_count {
            return Err(Error::InvalidFileSize);
        }
        let (key_start, key_end) = self.key_range_unchecked(row)?;
        self.row_entry_with_key_range(row, key_start, key_end)
    }

    pub(super) fn next_row_entry(&self, entry: RowEntry) -> Result<RowEntry> {
        let row = entry.row.checked_add(1).ok_or(Error::InvalidFileSize)?;
        if row >= self.row_count {
            return Err(Error::InvalidFileSize);
        }
        let key_start = entry.key_end;
        let length_or_checkpoint = self.key_length_or_checkpoint_at(row)?;
        let key_end = if (row + 1).is_multiple_of(KEY_END_CHECKPOINT_STRIDE) {
            length_or_checkpoint
        } else {
            key_start
                .checked_add(length_or_checkpoint)
                .ok_or(Error::InvalidFileSize)?
        };
        self.row_entry_with_key_range(row, key_start, key_end)
    }

    pub(super) fn previous_row_entry(&self, entry: RowEntry) -> Result<RowEntry> {
        let row = entry.row.checked_sub(1).ok_or(Error::InvalidFileSize)?;
        if (row + 1).is_multiple_of(KEY_END_CHECKPOINT_STRIDE) {
            // A checkpoint stores its cumulative end rather than its length,
            // so its start still requires the bounded random-access decoder.
            return self.row_entry(row);
        }
        let key_end = entry.key_start;
        let key_start = key_end
            .checked_sub(self.key_length_or_checkpoint_at(row)?)
            .ok_or_else(|| invalid("key length exceeds its cumulative end"))?;
        self.row_entry_with_key_range(row, key_start, key_end)
    }

    fn row_entry_with_key_range(
        &self,
        row: usize,
        key_start: usize,
        key_end: usize,
    ) -> Result<RowEntry> {
        if row >= self.row_count {
            return Err(Error::InvalidFileSize);
        }
        if key_start > key_end || key_end > self.key_suffixes.len() {
            return Err(invalid("key end stream is not monotonic"));
        }
        if row.checked_add(1).ok_or(Error::InvalidFileSize)? == self.row_count
            && key_end != self.key_suffixes.len()
        {
            return Err(invalid("key suffix arena has unowned bytes"));
        }
        let tag = self.row_tag_at(row)?;
        if tag & !ROW_TAG_KNOWN_BITS != 0 {
            return Err(invalid("row tag has unknown bits"));
        }
        let kind = RecordKind::from_wire(tag & ROW_TAG_KIND_MASK)
            .ok_or_else(|| invalid("unknown row kind"))?;
        if self.has_row_records() && kind != RecordKind::RowV2Columns {
            let (start, end) = self.sparse_row_range(row, None)?;
            if start != end {
                return Err(invalid("non-columnized row has a column record"));
            }
        }
        let version_delta = read_byte_plane_packed_at(
            self.version_deltas.get(self.body()),
            row,
            self.row_count,
            self.version_width,
        )?;
        let version = self
            .version_base
            .checked_add(version_delta)
            .ok_or_else(|| invalid("version delta overflows"))?;
        let mut meta = 0;
        if tag & ROW_TAG_HAS_OLD_VERSION != 0 {
            meta |= BIT_HAS_OLD_VERSION;
        }
        match kind {
            RecordKind::Tombstone => {
                meta |= BIT_DELETE;
            }
            RecordKind::BlobRef => {
                meta |= BIT_BLOB_REF;
                if self.flags & HAS_BLOB_REFS_FLAG == 0 {
                    return Err(invalid("BlobRef row has no BlobRef arena"));
                }
            }
            RecordKind::RawValue => {}
            RecordKind::RowV2Columns => {}
        }
        Ok(RowEntry {
            row,
            key_start,
            key_end,
            version,
            meta,
            kind,
        })
    }

    pub(super) fn key_suffix_at(&self, row: usize) -> Result<&[u8]> {
        let (start, end) = self.key_range_unchecked(row)?;
        if start > end || end > self.key_suffixes.len() {
            return Err(invalid("key suffix range is invalid"));
        }
        self.key_suffixes
            .get(self.body())
            .get(start..end)
            .ok_or(Error::InvalidFileSize)
    }

    fn decode_key_end_stride(
        &self,
        stride_start: usize,
        stride_len: usize,
        ends: &mut [usize; KEY_END_CHECKPOINT_STRIDE + 1],
    ) -> Result<()> {
        let stride_end = stride_start
            .checked_add(stride_len)
            .ok_or(Error::InvalidFileSize)?;
        if stride_len == 0
            || stride_len > KEY_END_CHECKPOINT_STRIDE
            || !stride_start.is_multiple_of(KEY_END_CHECKPOINT_STRIDE)
            || stride_end > self.row_count
        {
            return Err(Error::InvalidFileSize);
        }

        let bytes = self.key_ends.get(self.body());
        let expected_len = self
            .row_count
            .checked_mul(self.key_end_width)
            .ok_or(Error::InvalidFileSize)?;
        if bytes.len() != expected_len {
            return Err(Error::InvalidFileSize);
        }

        match self.key_end_width {
            2 => {
                let low = &bytes[..self.row_count];
                let high = &bytes[self.row_count..];
                self.fill_key_end_stride(stride_start, stride_len, ends, |row| {
                    usize::from(low[row]) | (usize::from(high[row]) << 8)
                })
            }
            4 => {
                let plane_1 = self.row_count;
                let plane_2 = plane_1 * 2;
                let plane_3 = plane_1 * 3;
                self.fill_key_end_stride(stride_start, stride_len, ends, |row| {
                    usize::from(bytes[row])
                        | (usize::from(bytes[plane_1 + row]) << 8)
                        | (usize::from(bytes[plane_2 + row]) << 16)
                        | (usize::from(bytes[plane_3 + row]) << 24)
                })
            }
            _ => Err(invalid("unsupported key-end width")),
        }
    }

    fn fill_key_end_stride(
        &self,
        stride_start: usize,
        stride_len: usize,
        ends: &mut [usize; KEY_END_CHECKPOINT_STRIDE + 1],
        mut encoded_at: impl FnMut(usize) -> usize,
    ) -> Result<()> {
        ends[0] = if stride_start == 0 {
            0
        } else {
            encoded_at(stride_start - 1)
        };
        for local_row in 0..stride_len {
            let row = stride_start + local_row;
            let encoded = encoded_at(row);
            let end = if (row + 1).is_multiple_of(KEY_END_CHECKPOINT_STRIDE) {
                encoded
            } else {
                ends[local_row]
                    .checked_add(encoded)
                    .ok_or(Error::InvalidFileSize)?
            };
            if end < ends[local_row] || end > self.key_suffixes.len() {
                return Err(invalid("key end stream is not monotonic"));
            }
            ends[local_row + 1] = end;
        }
        Ok(())
    }

    /// Returns the first row whose key suffix is greater than or equal to
    /// `target`.
    ///
    /// Key ends use one cumulative checkpoint per 64 rows. A conventional
    /// block-wide binary search would rescan up to 63 lengths for every key it
    /// probes. Locate the checkpoint stride first, decode that stride once, and
    /// then binary-search its validated ranges.
    pub(super) fn lower_bound_row(&self, target: &[u8]) -> Result<Option<RowEntry>> {
        let stride_count = self.row_count.div_ceil(KEY_END_CHECKPOINT_STRIDE);
        let mut left = 0usize;
        let mut right = stride_count;
        while left < right {
            let middle = left + (right - left) / 2;
            let row = middle
                .checked_mul(KEY_END_CHECKPOINT_STRIDE)
                .ok_or(Error::InvalidFileSize)?;
            if self.key_suffix_at(row)? < target {
                left = middle + 1;
            } else {
                right = middle;
            }
        }
        if left == 0 {
            return self.row_entry(0).map(Some);
        }

        let stride_start = (left - 1)
            .checked_mul(KEY_END_CHECKPOINT_STRIDE)
            .ok_or(Error::InvalidFileSize)?;
        let stride_end = stride_start
            .checked_add(KEY_END_CHECKPOINT_STRIDE)
            .ok_or(Error::InvalidFileSize)?
            .min(self.row_count);
        let stride_len = stride_end
            .checked_sub(stride_start)
            .ok_or(Error::InvalidFileSize)?;
        let mut ends = [0usize; KEY_END_CHECKPOINT_STRIDE + 1];
        self.decode_key_end_stride(stride_start, stride_len, &mut ends)?;

        let suffixes = self.key_suffixes.get(self.body());
        let mut left = 0usize;
        let mut right = stride_len;
        while left < right {
            let middle = left + (right - left) / 2;
            let suffix = suffixes
                .get(ends[middle]..ends[middle + 1])
                .ok_or(Error::InvalidFileSize)?;
            if suffix < target {
                left = middle + 1;
            } else {
                right = middle;
            }
        }
        if left == stride_len {
            return if stride_end == self.row_count {
                Ok(None)
            } else {
                self.row_entry(stride_end).map(Some)
            };
        }
        let row = stride_start
            .checked_add(left)
            .ok_or(Error::InvalidFileSize)?;
        self.row_entry_with_key_range(row, ends[left], ends[left + 1])
            .map(Some)
    }

    pub(super) fn key_suffix_for_entry(&self, entry: RowEntry) -> Result<&[u8]> {
        if entry.row >= self.row_count
            || entry.key_start > entry.key_end
            || entry.key_end > self.key_suffixes.len()
        {
            return Err(invalid("key suffix range is invalid"));
        }
        self.key_suffixes
            .get(self.body())
            .get(entry.key_start..entry.key_end)
            .ok_or(Error::InvalidFileSize)
    }

    pub(super) fn user_meta_for_entry(&self, entry: RowEntry) -> Result<&[u8]> {
        let bytes = self.user_metas.get(self.body());
        match self.user_meta_mode {
            USER_META_NONE => Ok(&bytes[..0]),
            USER_META_FIXED => {
                if !bytes.len().is_multiple_of(self.row_count) {
                    return Err(invalid("fixed user metadata arena is misaligned"));
                }
                let width = bytes.len() / self.row_count;
                if width == 0 || width > u8::MAX as usize {
                    return Err(invalid("fixed user metadata width is invalid"));
                }
                let start = entry.row.checked_mul(width).ok_or(Error::InvalidFileSize)?;
                let end = start.checked_add(width).ok_or(Error::InvalidFileSize)?;
                bytes.get(start..end).ok_or(Error::InvalidFileSize)
            }
            USER_META_OFFSETS16 | USER_META_OFFSETS32 => {
                let offset_width = if self.user_meta_mode == USER_META_OFFSETS16 {
                    2
                } else {
                    4
                };
                let offsets_len = self
                    .row_count
                    .checked_mul(offset_width)
                    .ok_or(Error::InvalidFileSize)?;
                let offsets = bytes
                    .get(..offsets_len)
                    .ok_or_else(|| invalid("user metadata offsets are truncated"))?;
                let values = &bytes[offsets_len..];
                let end = read_packed_at(offsets, entry.row, offset_width)? as usize;
                let start = if entry.row == 0 {
                    0
                } else {
                    read_packed_at(offsets, entry.row - 1, offset_width)? as usize
                };
                if start > end
                    || end > values.len()
                    || end.checked_sub(start).ok_or(Error::InvalidFileSize)? > u8::MAX as usize
                {
                    return Err(invalid("user metadata range is invalid"));
                }
                Ok(&values[start..end])
            }
            _ => Err(invalid("unknown user metadata mode")),
        }
    }

    pub(super) fn old_version_for_entry(&self, entry: RowEntry) -> Result<Option<u64>> {
        if entry.meta & BIT_HAS_OLD_VERSION == 0 {
            return Ok(None);
        }
        let ordinal = self.ranks_before(entry.row)?.2;
        let start = ordinal
            .checked_mul(VALUE_VERSION_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let end = start
            .checked_add(VALUE_VERSION_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let version = LittleEndian::read_u64(
            self.old_versions
                .get(self.body())
                .get(start..end)
                .ok_or_else(|| invalid("old-version arena is truncated"))?,
        );
        if version == 0 {
            return Err(invalid("old-version link is zero"));
        }
        Ok(Some(version))
    }

    pub(super) fn raw_value(&self, entry: RowEntry) -> Result<&[u8]> {
        if entry.kind != RecordKind::RawValue {
            return Err(invalid("raw value access requires a raw-value row"));
        }
        let ordinal = self.ranks_before(entry.row)?.0;
        let (start, end) = self.raw_value_range_at(ordinal)?;
        self.raw_values
            .get(self.body())
            .get(start..end)
            .ok_or_else(|| invalid("raw value is out of range"))
    }

    pub(super) fn blob_ref(&self, entry: RowEntry) -> Result<&[u8]> {
        if entry.kind != RecordKind::BlobRef {
            return Err(invalid("BlobRef access requires a BlobRef row"));
        }
        let ordinal = self.ranks_before(entry.row)?.1;
        let start = ordinal
            .checked_mul(BLOB_REF_WIRE_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let end = start
            .checked_add(BLOB_REF_WIRE_LEN)
            .ok_or(Error::InvalidFileSize)?;
        self.blob_refs
            .get(self.body())
            .get(start..end)
            .ok_or_else(|| invalid("BlobRef ordinal is out of range"))
    }

    fn column_layout(&self) -> ColumnLayout {
        ColumnLayout {
            row_count: self.row_count,
            column_count: self.hybrid_column_count(),
            directory_start: 0,
            directory_end: self.mode_section_1.len(),
            area_start: 0,
            area_end: self.mode_section_2.len(),
        }
    }

    fn hybrid_column_layout(&self) -> Result<ColumnLayout> {
        let row_end_width = self.hybrid_row_end_width();
        let directory_start = self
            .row_count
            .checked_mul(row_end_width)
            .ok_or(Error::InvalidFileSize)?;
        Ok(ColumnLayout {
            row_count: self.row_count,
            column_count: self.hybrid_column_count(),
            directory_start,
            directory_end: self.mode_section_1.len(),
            area_start: self.hybrid_row_area_len,
            area_end: self.mode_section_2.len(),
        })
    }

    fn implicit_column_layout(&self) -> Result<ColumnLayout> {
        if self.has_row_records() {
            self.hybrid_column_layout()
        } else {
            Ok(self.column_layout())
        }
    }

    fn sparse_row_range(&self, row: usize, previous_end: Option<usize>) -> Result<(usize, usize)> {
        let row_end_width = self.hybrid_row_end_width();
        let row_ends_len = self
            .row_count
            .checked_mul(row_end_width)
            .ok_or(Error::InvalidFileSize)?;
        let row_ends = self
            .mode_section_1
            .get(self.body())
            .get(..row_ends_len)
            .ok_or(Error::InvalidFileSize)?;
        let (start, end) = if let Some(start) = previous_end {
            let encoded = usize::try_from(read_byte_plane_packed_at(
                row_ends,
                row,
                self.row_count,
                row_end_width,
            )?)
            .map_err(|_| Error::InvalidFileSize)?;
            let end = if (row + 1).is_multiple_of(VALUE_END_CHECKPOINT_STRIDE) {
                if encoded < start {
                    return Err(invalid("end checkpoint precedes its values"));
                }
                encoded
            } else {
                start.checked_add(encoded).ok_or(Error::InvalidFileSize)?
            };
            (start, end)
        } else {
            read_end_range(
                row_ends,
                row,
                self.row_count,
                row_end_width,
                VALUE_END_CHECKPOINT_STRIDE,
            )?
        };
        if end > self.hybrid_row_area_len {
            return Err(invalid("column row range is invalid"));
        }
        Ok((start, end))
    }

    fn column_directory_entry(
        &self,
        layout: ColumnLayout,
        cursor: &mut usize,
        previous_id: u32,
        area_cursor: &mut usize,
    ) -> Result<(u32, ColumnDirectoryEntry)> {
        let directory = self.mode_section_1.get(self.body());
        let entries_end = layout.directory_end;
        if *cursor < layout.directory_start || *cursor >= entries_end {
            return Err(invalid("column directory cursor is out of range"));
        }
        let entry_start = *cursor;
        let delta = decode_var_u32(directory, cursor)?;
        let id = previous_id
            .checked_add(delta)
            .ok_or_else(|| invalid("column id delta overflows"))?;
        if delta == 0 || id == 0 {
            return Err(invalid("column id delta is zero"));
        }
        let tag = *directory
            .get(*cursor)
            .ok_or_else(|| invalid("column tag is truncated"))?;
        *cursor += 1;
        if tag & !COLUMN_KNOWN_TAG_BITS != 0 {
            return Err(invalid("column tag has unknown bits"));
        }
        let state_encoding = RowV2ColumnStateEncoding::from_wire(tag & COLUMN_STATE_MASK)
            .ok_or_else(|| invalid("unknown column state encoding"))?;
        let value_encoding =
            RowV2ColumnValueEncoding::from_wire((tag & COLUMN_VALUE_MASK) >> COLUMN_VALUE_SHIFT)
                .ok_or_else(|| invalid("unknown column value encoding"))?;
        let value_count = decode_var_u32(directory, cursor)? as usize;
        let aux = if tag & COLUMN_HAS_AUX != 0 {
            decode_var_u32(directory, cursor)?
        } else {
            0
        };
        let state_start = match state_encoding {
            RowV2ColumnStateEncoding::AllValue | RowV2ColumnStateEncoding::AllNull => 0,
            RowV2ColumnStateEncoding::Bitmaps => {
                let start = *area_cursor;
                let state_len = decode_var_u32(directory, cursor)? as usize;
                if state_len != layout.row_count.div_ceil(8) * 2 {
                    return Err(invalid("column bitmap length is invalid"));
                }
                let rank_len = decode_var_u32(directory, cursor)? as usize;
                if rank_len
                    != layout.row_count.div_ceil(RANK_CHECKPOINT_STRIDE) * COLUMN_RANK_ENTRY_LEN
                {
                    return Err(invalid("column rank length is invalid"));
                }
                *area_cursor = area_cursor
                    .checked_add(state_len)
                    .and_then(|end| end.checked_add(rank_len))
                    .ok_or(Error::InvalidFileSize)?;
                self.mode_section_2
                    .start
                    .checked_add(start)
                    .ok_or(Error::InvalidFileSize)?
            }
        };
        let inline = tag & COLUMN_INLINE_VALUE != 0;
        if inline && value_count == 0 {
            return Err(invalid("empty column cannot carry inline data"));
        }
        let (value_start, value_len) = if value_count == 0 {
            (0, 0)
        } else if inline {
            let len = decode_var_u32(directory, cursor)? as usize;
            let start = *cursor;
            let end = start.checked_add(len).ok_or(Error::InvalidFileSize)?;
            if end > entries_end {
                return Err(invalid("inline column value is truncated"));
            }
            *cursor = end;
            (
                self.mode_section_1
                    .start
                    .checked_add(start)
                    .ok_or(Error::InvalidFileSize)?,
                len,
            )
        } else {
            let start = *area_cursor;
            let len = decode_var_u32(directory, cursor)? as usize;
            *area_cursor = area_cursor.checked_add(len).ok_or(Error::InvalidFileSize)?;
            (
                self.mode_section_2
                    .start
                    .checked_add(start)
                    .ok_or(Error::InvalidFileSize)?,
                len,
            )
        };
        if *cursor > entries_end || *cursor <= entry_start {
            return Err(invalid("column directory entry is invalid"));
        }
        if *area_cursor > layout.area_end {
            return Err(invalid("column area reference is out of range"));
        }
        if self.is_referenced_layout() {
            if state_encoding != RowV2ColumnStateEncoding::AllValue || value_count == 0 {
                return Err(invalid(
                    "referenced column has an invalid state or value count",
                ));
            }
        } else if state_encoding == RowV2ColumnStateEncoding::AllValue
            && value_count != layout.row_count
        {
            return Err(invalid("all-value column has an invalid value count"));
        }
        if state_encoding == RowV2ColumnStateEncoding::AllNull && value_count != 0 {
            return Err(invalid("all-null column has values"));
        }
        if (value_count == 0) != (value_encoding == RowV2ColumnValueEncoding::NoValues) {
            return Err(invalid("column value count and encoding disagree"));
        }
        if value_count > layout.row_count {
            return Err(invalid("column value count exceeds block rows"));
        }
        if value_encoding == RowV2ColumnValueEncoding::FixedWidth && aux == 0 {
            return Err(invalid("fixed-width column has zero width"));
        }
        if value_encoding != RowV2ColumnValueEncoding::FixedWidth && aux != 0 {
            return Err(invalid("column encoding has unexpected auxiliary data"));
        }
        if inline && value_encoding != RowV2ColumnValueEncoding::Constant {
            return Err(invalid("only constant values may be inline"));
        }
        let mut decoded_tag = tag & (COLUMN_STATE_MASK | COLUMN_VALUE_MASK);
        let value_len_or_width = if value_encoding == RowV2ColumnValueEncoding::FixedWidth {
            if (aux as usize).checked_mul(value_count) != Some(value_len) {
                decoded_tag |= COLUMN_INVALID_FIXED_WIDTH_PAYLOAD;
            }
            aux
        } else {
            u32::try_from(value_len).map_err(|_| Error::InvalidFileSize)?
        };
        Ok((
            id,
            ColumnDirectoryEntry {
                state_start: u32::try_from(state_start).map_err(|_| Error::InvalidFileSize)?,
                value_start: u32::try_from(value_start).map_err(|_| Error::InvalidFileSize)?,
                value_len_or_width,
                value_count: u16::try_from(value_count).map_err(|_| Error::InvalidFileSize)?,
                tag: decoded_tag,
            },
        ))
    }

    fn decode_column_directory(&self) -> Result<ColumnDirectory> {
        let layout = self.implicit_column_layout()?;
        let mut entries = Vec::with_capacity(layout.column_count);
        let mut ids = Vec::with_capacity(layout.column_count);
        let mut cursor = layout.directory_start;
        let mut area_cursor = layout.area_start;
        let mut previous_id = 0u32;
        for _ in 0..layout.column_count {
            let (id, column) =
                self.column_directory_entry(layout, &mut cursor, previous_id, &mut area_cursor)?;
            previous_id = id;
            ids.push(id);
            entries.push(column);
        }
        if cursor != layout.directory_end || area_cursor != layout.area_end {
            return Err(invalid("column entries do not consume their block ranges"));
        }
        Ok(ColumnDirectory {
            ids: ids.into_boxed_slice(),
            entries: entries.into_boxed_slice(),
        })
    }

    fn column_directory(&self) -> &ColumnDirectory {
        &self.column_directory
    }

    fn column_rank_checkpoint(
        &self,
        column: &ColumnDirectoryEntry,
        checkpoint: usize,
    ) -> Result<usize> {
        let rank_count = self.row_count.div_ceil(RANK_CHECKPOINT_STRIDE);
        if checkpoint >= rank_count {
            return Err(Error::InvalidFileSize);
        }
        let start = column.state_start as usize
            + self.row_count.div_ceil(8) * 2
            + checkpoint * COLUMN_RANK_ENTRY_LEN;
        let entry = self
            .body()
            .get(start..start + COLUMN_RANK_ENTRY_LEN)
            .ok_or_else(invalid_file_size)?;
        Ok(LittleEndian::read_u32(entry) as usize)
    }

    #[inline]
    fn state_and_rank(
        &self,
        layout: ColumnLayout,
        column: &ColumnDirectoryEntry,
        local_row: usize,
    ) -> Result<(RowV2CellState, usize)> {
        if local_row >= layout.row_count {
            return Err(invalid("column row is out of range"));
        }
        match column.state_encoding() {
            RowV2ColumnStateEncoding::AllValue => Ok((RowV2CellState::Value, local_row)),
            RowV2ColumnStateEncoding::AllNull => Ok((RowV2CellState::Null, 0)),
            RowV2ColumnStateEncoding::Bitmaps => {
                let bitmap_bytes = layout.row_count.div_ceil(8);
                let value_bits_start = column.state_start as usize;
                let value_bits_end = value_bits_start + bitmap_bytes;
                let value_bits = self
                    .body()
                    .get(value_bits_start..value_bits_end)
                    .ok_or_else(invalid_file_size)?;
                let null_bits = self
                    .body()
                    .get(value_bits_end..value_bits_end + bitmap_bytes)
                    .ok_or_else(invalid_file_size)?;
                let bit = 1u8 << (local_row % 8);
                let value = value_bits[local_row / 8] & bit != 0;
                let null = null_bits[local_row / 8] & bit != 0;
                if value && null {
                    return Err(invalid("column value and null bitmaps overlap"));
                }
                let checkpoint = local_row / RANK_CHECKPOINT_STRIDE;
                let chunk_start = checkpoint * RANK_CHECKPOINT_STRIDE;
                // The outer block checksum owns checkpoint integrity. Decode
                // the selected checkpoint and count only values preceding the
                // selected row within this stride.
                let base = self.column_rank_checkpoint(column, checkpoint)?;
                let start_byte = chunk_start / 8;
                let end_byte = local_row / 8;
                let mut preceding = value_bits[start_byte..end_byte]
                    .iter()
                    .map(|byte| byte.count_ones() as usize)
                    .sum::<usize>();
                if !local_row.is_multiple_of(8) {
                    let mask = (1u8 << (local_row % 8)) - 1;
                    preceding += (value_bits[end_byte] & mask).count_ones() as usize;
                }
                let rank = base.checked_add(preceding).ok_or_else(invalid_file_size)?;
                let state = if value {
                    RowV2CellState::Value
                } else if null {
                    RowV2CellState::Null
                } else {
                    RowV2CellState::Absent
                };
                if (state == RowV2CellState::Value && rank >= column.value_count())
                    || rank > column.value_count()
                {
                    return Err(invalid("column rank exceeds value count"));
                }
                Ok((state, rank))
            }
        }
    }

    fn forward_state_and_rank(
        &self,
        layout: ColumnLayout,
        column: &ColumnDirectoryEntry,
        local_row: usize,
        cursor: ForwardColumnCursor,
    ) -> Result<(RowV2CellState, usize)> {
        if local_row >= layout.row_count {
            return Err(invalid("column row is out of range"));
        }
        let state = match column.state_encoding() {
            RowV2ColumnStateEncoding::AllValue => {
                if cursor.rank != local_row {
                    return Err(invalid("all-value column rank is inconsistent"));
                }
                RowV2CellState::Value
            }
            RowV2ColumnStateEncoding::AllNull => {
                if cursor.rank != 0 {
                    return Err(invalid("all-null column has a value rank"));
                }
                RowV2CellState::Null
            }
            RowV2ColumnStateEncoding::Bitmaps => {
                let bitmap_bytes = layout.row_count.div_ceil(8);
                let value_bits_start = column.state_start as usize;
                let value_bits_end = value_bits_start + bitmap_bytes;
                let value_bits = self
                    .body()
                    .get(value_bits_start..value_bits_end)
                    .ok_or_else(invalid_file_size)?;
                let null_bits = self
                    .body()
                    .get(value_bits_end..value_bits_end + bitmap_bytes)
                    .ok_or_else(invalid_file_size)?;
                let bit = 1u8 << (local_row % 8);
                let value = value_bits[local_row / 8] & bit != 0;
                let null = null_bits[local_row / 8] & bit != 0;
                if value && null {
                    return Err(invalid("column value and null bitmaps overlap"));
                }
                if value {
                    RowV2CellState::Value
                } else if null {
                    RowV2CellState::Null
                } else {
                    RowV2CellState::Absent
                }
            }
        };
        if (state == RowV2CellState::Value && cursor.rank >= column.value_count())
            || cursor.rank > column.value_count()
        {
            return Err(invalid("column rank exceeds value count"));
        }
        Ok((state, cursor.rank))
    }

    fn column_value_bytes(&self, column: &ColumnDirectoryEntry) -> Result<(&[u8], usize)> {
        if column.tag & COLUMN_INVALID_FIXED_WIDTH_PAYLOAD != 0 {
            return Err(invalid("fixed-width column payload is invalid"));
        }
        let start = column.value_start as usize;
        let bytes = self
            .body()
            .get(start..start + column.value_len())
            .ok_or_else(invalid_file_size)?;
        Ok((bytes, start))
    }

    fn variable_end_before(&self, column: &ColumnDirectoryEntry, rank: usize) -> Result<usize> {
        let width = match column.value_encoding() {
            RowV2ColumnValueEncoding::Offset16 => 2,
            RowV2ColumnValueEncoding::Offset32 => 4,
            _ => return Ok(0),
        };
        if rank == 0 {
            return Ok(0);
        }
        let (bytes, _) = self.column_value_bytes(column)?;
        // Decoded column counts fit u16; offset words are two or four bytes.
        let offsets_len = column.value_count() * width;
        let offsets = bytes
            .get(..offsets_len)
            .ok_or_else(|| invalid("column offsets are truncated"))?;
        usize::try_from(read_byte_plane_packed_at(
            offsets,
            rank - 1,
            column.value_count(),
            width,
        )?)
        .map_err(|_| Error::InvalidFileSize)
    }

    fn column_value(
        &self,
        column: &ColumnDirectoryEntry,
        rank: usize,
        variable_start: usize,
    ) -> Result<(MaterializedValue, usize)> {
        let (bytes, body_start) = self.column_value_bytes(column)?;
        let (local, variable_end) = match column.value_encoding() {
            RowV2ColumnValueEncoding::NoValues => {
                return Err(invalid("NoValues column has a value state"));
            }
            RowV2ColumnValueEncoding::FixedWidth => {
                let width = column.value_len_or_width as usize;
                // column_value_bytes has already checked the cached extent error.
                if rank >= column.value_count() {
                    return Err(invalid("column value rank is out of range"));
                }
                if width > 1 {
                    return Ok((
                        MaterializedValue::BytePlane {
                            start: body_start,
                            rank,
                            count: column.value_count(),
                            width,
                        },
                        variable_start,
                    ));
                }
                let start = rank * width;
                ((start, start + width), variable_start)
            }
            RowV2ColumnValueEncoding::Constant => {
                if rank >= column.value_count() {
                    return Err(invalid("constant column payload is invalid"));
                }
                ((0, bytes.len()), variable_start)
            }
            RowV2ColumnValueEncoding::Offset16 | RowV2ColumnValueEncoding::Offset32 => {
                let width = if column.value_encoding() == RowV2ColumnValueEncoding::Offset16 {
                    2
                } else {
                    4
                };
                let offsets_len = column.value_count() * width;
                let offsets = bytes
                    .get(..offsets_len)
                    .ok_or_else(|| invalid("column offsets are truncated"))?;
                let values = &bytes[offsets_len..];
                let end = read_column_value_end(
                    offsets,
                    rank,
                    column.value_count(),
                    width,
                    variable_start,
                    values.len(),
                )?;
                ((offsets_len + variable_start, offsets_len + end), end)
            }
            RowV2ColumnValueEncoding::Dictionary => (
                decode_dictionary_value_range(bytes, column.value_count(), rank)?,
                variable_start,
            ),
        };
        Ok((
            MaterializedValue::Contiguous {
                start: body_start + local.0,
                end: body_start + local.1,
            },
            variable_end,
        ))
    }

    pub(super) fn materialize_row_for_entry(
        &self,
        entry: RowEntry,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<()> {
        let layout = self.prepare_row_for_entry(entry, buffer)?;
        if buffer.is_materialized() {
            return Ok(());
        }
        let result = (|| {
            if buffer.value.len() < layout.encoded_len {
                buffer.value.resize(layout.encoded_len, 0);
            }
            Self::encode_collected_row(
                &layout,
                &mut buffer.value[..layout.encoded_len],
                &buffer.cells,
                self.body(),
            )?;
            buffer.value_len = layout.encoded_len;
            buffer.state = RowMaterializationState::Materialized {
                row: entry.row,
                layout,
            };
            #[cfg(test)]
            {
                buffer.encodings += 1;
            }
            Ok(())
        })();
        if result.is_err() {
            buffer.invalidate_column_cache();
        }
        result
    }

    fn prepare_row_for_entry(
        &self,
        entry: RowEntry,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<RowV2Layout> {
        if let Some(layout) = buffer.prepared_layout_for(entry.row) {
            return Ok(layout);
        }
        buffer.clear_current_row();
        let result = (|| {
            let layout = self.collect_row_v2_for_entry(entry, buffer)?;
            let summary = self.row_summary(entry)?;
            if layout.encoded_len != summary.logical_len
                || buffer.cells.len() != summary.present_count
            {
                return Err(invalid("row summary differs from reconstructed RowV2"));
            }
            if self.has_implicit_columns() {
                buffer.commit_column_cache(self.implicit_column_layout()?)?;
            }
            buffer.reusable_row = Some(entry.row + 1);
            buffer.state = RowMaterializationState::Prepared {
                row: entry.row,
                layout,
            };
            #[cfg(test)]
            {
                buffer.preparations += 1;
            }
            Ok(layout)
        })();
        if result.is_err() {
            buffer.invalidate_column_cache();
        }
        result
    }

    pub(super) fn encode_value_for_point_get(
        &self,
        entry: RowEntry,
        user_meta: &[u8],
        output: &mut Vec<u8>,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<()> {
        let result = (|| {
            let layout = self.prepare_row_for_entry(entry, buffer)?;
            let payload = Value::prepare_encoded_value(
                output,
                entry.meta,
                entry.version,
                user_meta,
                layout.encoded_len,
            );
            Self::encode_collected_row(&layout, payload, &buffer.cells, self.body())?;
            #[cfg(test)]
            {
                buffer.encodings += 1;
            }
            Ok(())
        })();
        if result.is_err() {
            buffer.invalidate_column_cache();
        }
        result
    }

    fn collect_row_v2_for_entry(
        &self,
        entry: RowEntry,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<RowV2Layout> {
        if entry.kind != RecordKind::RowV2Columns {
            return Err(invalid("column access requires a columnized RowV2 row"));
        }
        match self.mode {
            BlockMode::Raw => Err(invalid("Raw block contains a columnized row")),
            BlockMode::Hybrid if self.is_referenced_layout() => {
                self.collect_referenced_row_for_entry(entry, buffer)
            }
            BlockMode::Hybrid if self.has_implicit_columns() => {
                self.collect_implicit_row_for_entry(entry, buffer)
            }
            BlockMode::Hybrid if self.hybrid_column_count() == 0 => {
                self.collect_sparse_row_for_entry(entry, buffer)
            }
            BlockMode::Hybrid => Err(invalid("Hybrid block has no row or column data")),
        }
    }

    fn collect_implicit_row_for_entry(
        &self,
        entry: RowEntry,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<RowV2Layout> {
        let (mut row_cursor, row_record_end) = if self.has_row_records() {
            let previous_end = if buffer.reusable_row == Some(entry.row) {
                buffer.row_record_end
            } else {
                None
            };
            let (cursor, end) = self.sparse_row_cursor(entry.row, previous_end)?;
            (cursor, Some(end))
        } else {
            (SparseRowCursor::default(), None)
        };
        let directory = self.column_directory();
        let (column_layout, use_forward_cursors) =
            if let Some(layout) = buffer.reusable_layout_for(entry.row) {
                if buffer.column_cursors.len() != directory.entries.len() {
                    return Err(Error::InvalidFileSize);
                }
                (layout, true)
            } else {
                buffer.invalidate_column_cache();
                let layout = self.implicit_column_layout()?;
                (layout, false)
            };
        buffer.row_record_end = row_record_end;
        buffer.cells.clear();
        buffer.pending_column_cursors.clear();
        buffer
            .pending_column_cursors
            .reserve(directory.entries.len().min(64));
        // Grow row-cell scratch as fields are found; a sparse point read need
        // not reserve one materialized cell for every column in the block.
        buffer.cells.reserve(directory.entries.len().min(64));
        let mut row_layout = RowV2LayoutBuilder::default();
        let mut row_cell = row_cursor.next_cell()?;
        for (index, (&id, column)) in directory
            .ids
            .iter()
            .zip(directory.entries.iter())
            .enumerate()
        {
            while let Some(cell) = row_cell {
                if cell.id >= id {
                    break;
                }
                row_layout.add(cell)?;
                buffer.cells.push(cell);
                row_cell = row_cursor.next_cell()?;
            }
            if row_cell.is_some_and(|cell| cell.id == id) {
                return Err(invalid("row record duplicates an implicit column"));
            }
            let (state, rank, mut next_cursor) = if use_forward_cursors {
                let cursor = *buffer
                    .column_cursors
                    .get(index)
                    .ok_or_else(invalid_file_size)?;
                let (state, rank) =
                    self.forward_state_and_rank(column_layout, column, entry.row, cursor)?;
                (state, rank, cursor)
            } else {
                let (state, rank) = self.state_and_rank(column_layout, column, entry.row)?;
                let cursor = ForwardColumnCursor {
                    rank,
                    variable_end: self.variable_end_before(column, rank)?,
                };
                (state, rank, cursor)
            };
            if state == RowV2CellState::Absent {
                buffer.pending_column_cursors.push(next_cursor);
                continue;
            }
            let value = if state == RowV2CellState::Value {
                let (value, variable_end) =
                    self.column_value(column, rank, next_cursor.variable_end)?;
                next_cursor.rank += 1;
                next_cursor.variable_end = variable_end;
                value
            } else {
                MaterializedValue::None
            };
            buffer.pending_column_cursors.push(next_cursor);
            let cell = MaterializedCell { id, state, value };
            row_layout.add(cell)?;
            buffer.cells.push(cell);
        }
        while let Some(cell) = row_cell {
            row_layout.add(cell)?;
            buffer.cells.push(cell);
            row_cell = row_cursor.next_cell()?;
        }
        row_layout.finish()
    }

    fn collect_sparse_row_for_entry(
        &self,
        entry: RowEntry,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<RowV2Layout> {
        let previous_end = if buffer.reusable_row == Some(entry.row) {
            buffer.row_record_end
        } else {
            None
        };
        let (mut cursor, end) = self.sparse_row_cursor(entry.row, previous_end)?;
        buffer.cells.clear();
        buffer.cells.reserve(cursor.remaining.min(64));
        let mut row_layout = RowV2LayoutBuilder::default();
        while let Some(cell) = cursor.next_cell()? {
            row_layout.add(cell)?;
            buffer.cells.push(cell);
        }
        buffer.row_record_end = Some(end);
        row_layout.finish()
    }

    fn sparse_row_cursor(
        &self,
        row: usize,
        previous_end: Option<usize>,
    ) -> Result<(SparseRowCursor<'_>, usize)> {
        let (start, end) = self.sparse_row_range(row, previous_end)?;
        if start == end {
            return Err(invalid("columnized row has no row record"));
        }
        let area = self.mode_section_2.get(self.body());
        let record = area
            .get(start..end)
            .ok_or_else(|| invalid("row record range is invalid"))?;
        let body_start = self
            .mode_section_2
            .start
            .checked_add(start)
            .ok_or(Error::InvalidFileSize)?;
        Ok((SparseRowCursor::new(record, body_start)?, end))
    }

    fn collect_referenced_row_for_entry(
        &self,
        entry: RowEntry,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<RowV2Layout> {
        let (start, end) = self.sparse_row_range(entry.row, None)?;
        if start == end {
            return Err(invalid("columnized row has no referenced record"));
        }
        let record = self
            .mode_section_2
            .get(self.body())
            .get(start..end)
            .ok_or_else(|| invalid("referenced row range is invalid"))?;
        let mut cursor = 0usize;
        let count = decode_var_u32(record, &mut cursor)? as usize;
        if count > 2 * u16::MAX as usize {
            return Err(invalid("referenced cell count is out of range"));
        }
        buffer.cells.clear();
        buffer.cells.reserve(count.min(64));
        let mut previous_id = 0u32;
        let mut row_layout = RowV2LayoutBuilder::default();
        for _ in 0..count {
            let tag = decode_var_u64(record, &mut cursor)?;
            let delta = u32::try_from(tag >> 1)
                .map_err(|_| invalid("referenced column ID delta overflows"))?;
            if delta == 0 {
                return Err(invalid("referenced column ID delta is zero"));
            }
            let id = previous_id
                .checked_add(delta)
                .ok_or_else(|| invalid("referenced column ID overflows"))?;
            let (state, value) = if tag & 1 != 0 {
                (RowV2CellState::Null, MaterializedValue::None)
            } else {
                let token = *record
                    .get(cursor)
                    .ok_or_else(|| invalid("referenced value token is truncated"))?;
                cursor = cursor.checked_add(1).ok_or(Error::InvalidFileSize)?;
                let value = if token <= HYBRID_LONG_INLINE_TOKEN {
                    let len = if token <= HYBRID_INLINE_MAX_LEN {
                        token as usize
                    } else {
                        decode_var_u32(record, &mut cursor)? as usize
                    };
                    let value_end = cursor.checked_add(len).ok_or(Error::InvalidFileSize)?;
                    if value_end > record.len() {
                        return Err(invalid("referenced inline value is truncated"));
                    }
                    let value_start = self
                        .mode_section_2
                        .start
                        .checked_add(start)
                        .and_then(|base| base.checked_add(cursor))
                        .ok_or(Error::InvalidFileSize)?;
                    cursor = value_end;
                    MaterializedValue::Contiguous {
                        start: value_start,
                        end: value_start.checked_add(len).ok_or(Error::InvalidFileSize)?,
                    }
                } else {
                    let ordinal = if token == HYBRID_EXTERNAL_ESCAPE_TOKEN {
                        decode_var_u32(record, &mut cursor)? as usize
                    } else {
                        usize::from(token - HYBRID_EXTERNAL_BASE_TOKEN)
                    };
                    let directory = self.column_directory();
                    let index = directory
                        .ids
                        .binary_search(&id)
                        .map_err(|_| invalid("referenced column is missing"))?;
                    let column = &directory.entries[index];
                    if ordinal >= column.value_count() {
                        return Err(invalid("referenced ordinal is out of range"));
                    }
                    let variable_start = self.variable_end_before(column, ordinal)?;
                    self.column_value(column, ordinal, variable_start)?.0
                };
                (RowV2CellState::Value, value)
            };
            let cell = MaterializedCell { id, state, value };
            row_layout.add(cell)?;
            buffer.cells.push(cell);
            previous_id = id;
        }
        if cursor != record.len() {
            return Err(invalid("referenced row has trailing bytes"));
        }
        row_layout.finish()
    }

    fn encode_collected_row(
        layout: &RowV2Layout,
        output: &mut [u8],
        cells: &[MaterializedCell],
        body: &[u8],
    ) -> Result<()> {
        let mut writer = RowV2OutputWriter::new(*layout, output)?;
        for &cell in cells {
            writer.write_cell(cell, body)?;
        }
        writer.finish()
    }
}

/// Test-only observations of real decoding work, shared with retained rows.
#[cfg(test)]
#[derive(Default)]
struct SplitReadCounts {
    inline_index_builds: AtomicUsize,
    inline_index_entries: AtomicUsize,
    inline_fallback_scans: AtomicUsize,
    directory_searches: AtomicUsize,
    value_layout_preparations: AtomicUsize,
    variable_value_preparations: AtomicUsize,
}

/// Immutable value layout, prepared only when a selected non-NULL cell is read.
/// Row state and rank remain outside this cache; errors in individual
/// dictionary indexes or values must not invalidate otherwise readable rows.
enum PreparedColumnValue {
    FixedWidth {
        payload: Section,
        width: usize,
    },
    Constant {
        payload: Section,
    },
    Variable {
        offsets: Section,
        payload: Section,
        width: usize,
    },
    Dictionary {
        payload: Section,
        header: DictionaryHeader,
    },
}

impl PreparedColumnValue {
    fn new(view: &SplitColumnsBlockView, column: &ColumnDirectoryEntry) -> Result<Self> {
        let (bytes, start) = view.column_value_bytes(column)?;
        let end = start + bytes.len();
        let payload = Section::new(start, end);
        match column.value_encoding() {
            RowV2ColumnValueEncoding::NoValues => Err(invalid("NoValues column has a value state")),
            RowV2ColumnValueEncoding::FixedWidth => {
                let width = column.value_len_or_width as usize;
                Ok(Self::FixedWidth { payload, width })
            }
            RowV2ColumnValueEncoding::Constant => Ok(Self::Constant { payload }),
            RowV2ColumnValueEncoding::Offset16 | RowV2ColumnValueEncoding::Offset32 => {
                if column.value_count() == 0 {
                    return Err(invalid("variable column has no values"));
                }
                let width = if column.value_encoding() == RowV2ColumnValueEncoding::Offset16 {
                    2
                } else {
                    4
                };
                let offsets_len = column.value_count() * width;
                if offsets_len > bytes.len() {
                    return Err(invalid("column offsets are truncated"));
                }
                let offsets_end = start + offsets_len;
                // Each cell reads its two cumulative ends directly. Retain
                // only the checked extents; unrequested values stay lazy.
                Ok(Self::Variable {
                    offsets: Section::new(start, offsets_end),
                    payload: Section::new(offsets_end, payload.end),
                    width,
                })
            }
            RowV2ColumnValueEncoding::Dictionary => Ok(Self::Dictionary {
                payload,
                header: DictionaryHeader::parse(bytes, column.value_count())?,
            }),
        }
    }

    fn cell<'a>(
        &self,
        body: &'a [u8],
        rank: usize,
        value_count: usize,
        scratch: &'a mut Vec<u8>,
    ) -> Result<RowCell<'a>> {
        if rank >= value_count {
            return Err(invalid("column value rank is out of range"));
        }
        let value = match self {
            Self::FixedWidth { payload, width } => {
                let bytes = payload.get(body);
                if *width == 1 {
                    &bytes[rank..rank + 1]
                } else {
                    scratch.clear();
                    scratch.reserve(*width);
                    scratch.extend(bytes.chunks_exact(value_count).map(|plane| plane[rank]));
                    scratch.as_slice()
                }
            }
            Self::Constant { payload } => payload.get(body),
            Self::Variable {
                offsets,
                payload,
                width,
            } => {
                let offsets = offsets.get(body);
                let start = if rank == 0 {
                    0
                } else {
                    usize::try_from(read_byte_plane_packed_at(
                        offsets,
                        rank - 1,
                        value_count,
                        *width,
                    )?)
                    .map_err(|_| Error::InvalidFileSize)?
                };
                let end = read_column_value_end(
                    offsets,
                    rank,
                    value_count,
                    *width,
                    start,
                    payload.len(),
                )?;
                payload
                    .get(body)
                    .get(start..end)
                    .ok_or_else(invalid_file_size)?
            }
            Self::Dictionary { payload, header } => {
                let bytes = payload.get(body);
                let (start, end) = header.value_range(bytes, rank)?;
                bytes.get(start..end).ok_or_else(invalid_file_size)?
            }
        };
        Ok(RowCell::Value(value))
    }
}

/// One column binding borrowed by a synchronous scan loop. Its decoder stays
/// on the stack and is initialized only for the first non-NULL selected cell.
struct SplitColumnReader<'a> {
    view: &'a SplitColumnsBlockView,
    column: Option<&'a ColumnDirectoryEntry>,
    prepared: Option<Result<PreparedColumnValue>>,
}

impl SplitColumnReader<'_> {
    fn read_cell<'a>(
        &'a mut self,
        row: usize,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<RowCell<'a>>> {
        self.view.validate_cell_row(row)?;
        let Some(column) = self.column else {
            return Ok(None);
        };
        let (state, rank) =
            self.view
                .state_and_rank(self.view.implicit_column_layout()?, column, row)?;
        let cell = match state {
            RowV2CellState::Absent => RowCell::Missing,
            RowV2CellState::Null => RowCell::Null,
            RowV2CellState::Value => {
                let view = self.view;
                let prepared = self
                    .prepared
                    .get_or_insert_with(|| view.prepare_column_value(column));
                prepared.as_ref().map_err(Clone::clone)?.cell(
                    self.view.body(),
                    rank,
                    column.value_count(),
                    scratch,
                )?
            }
        };
        Ok(Some(cell))
    }
}

impl ColumnReader for SplitColumnReader<'_> {
    fn cell<'a>(
        &'a mut self,
        row: usize,
        scratch: &'a mut Vec<u8>,
    ) -> storage::Result<Option<RowCell<'a>>> {
        self.read_cell(row, scratch)
            .map_err(|error| anyhow::Error::new(error).into())
    }
}

impl SplitColumnsBlockView {
    fn validate_cell_row(&self, row: usize) -> Result<()> {
        let tag = self.row_tag_at(row)?;
        if self.mode != BlockMode::Hybrid
            || self.is_referenced_layout()
            || tag & !ROW_TAG_KNOWN_BITS != 0
            || tag & ROW_TAG_KIND_MASK != RecordKind::RowV2Columns as u8
        {
            return Err(invalid("row does not support direct cell reads"));
        }
        Ok(())
    }

    fn find_column(&self, column_id: i64) -> Option<&ColumnDirectoryEntry> {
        let column_id = u32::try_from(column_id).ok()?;
        if !self.has_implicit_columns() {
            return None;
        }
        let directory = self.column_directory();
        #[cfg(test)]
        self.read_counts
            .directory_searches
            .fetch_add(1, Ordering::Relaxed);
        directory
            .ids
            .binary_search(&column_id)
            .ok()
            .map(|index| &directory.entries[index])
    }

    fn prepare_column_value(&self, column: &ColumnDirectoryEntry) -> Result<PreparedColumnValue> {
        #[cfg(test)]
        {
            self.read_counts
                .value_layout_preparations
                .fetch_add(1, Ordering::Relaxed);
            if matches!(
                column.value_encoding(),
                RowV2ColumnValueEncoding::Offset16 | RowV2ColumnValueEncoding::Offset32
            ) {
                self.read_counts
                    .variable_value_preparations
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        PreparedColumnValue::new(self, column)
    }

    /// A missing directory ID belongs to the row area. A selected column's
    /// Missing cell is authoritative and must never fall back to the row area.
    fn column_cell<'a>(
        &'a self,
        row: usize,
        column_id: i64,
        scratch: &'a mut Vec<u8>,
    ) -> Result<Option<RowCell<'a>>> {
        self.validate_cell_row(row)?;
        let Some(column) = self.find_column(column_id) else {
            return Ok(None);
        };
        let (state, rank) = self.state_and_rank(self.implicit_column_layout()?, column, row)?;
        let cell = match state {
            RowV2CellState::Absent => RowCell::Missing,
            RowV2CellState::Null => RowCell::Null,
            RowV2CellState::Value => self.prepare_column_value(column)?.cell(
                self.body(),
                rank,
                column.value_count(),
                scratch,
            )?,
        };
        Ok(Some(cell))
    }

    #[cfg(test)]
    pub(super) fn variable_value_preparations(&self) -> usize {
        self.read_counts
            .variable_value_preparations
            .load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn column_lookup_counts(&self) -> (usize, usize) {
        (
            self.read_counts.directory_searches.load(Ordering::Relaxed),
            self.read_counts
                .value_layout_preparations
                .load(Ordering::Relaxed),
        )
    }

    #[cfg(test)]
    pub(super) fn indexed_inline_rows(&self) -> usize {
        self.read_counts.inline_index_builds.load(Ordering::Relaxed)
    }

    #[cfg(test)]
    pub(super) fn inline_index_counts(&self) -> (usize, usize) {
        (
            self.read_counts
                .inline_index_entries
                .load(Ordering::Relaxed),
            self.read_counts
                .inline_fallback_scans
                .load(Ordering::Relaxed),
        )
    }

    /// Retains a row without parsing its cells. Inline records are indexed
    /// only when a requested field belongs outside the selected columns.
    pub(super) fn row_value(self: &Arc<Self>, row: usize, logical_len: usize) -> Result<RowValue> {
        if row >= self.row_count {
            return Err(invalid("row view index is out of range"));
        }
        if !self.has_row_records() {
            return Ok(RowValue::from_columns(self.clone(), row, logical_len));
        }
        let indexed = SplitIndexedRow {
            block: self.clone(),
            row,
            requested_columns: OnceLock::new(),
            inline_index: OnceLock::new(),
        };
        Ok(RowValue::from_columns(Arc::new(indexed), row, logical_len))
    }
}

impl RowBlock for SplitColumnsBlockView {
    fn cell<'a>(
        &'a self,
        row: usize,
        column_id: i64,
        scratch: &'a mut Vec<u8>,
    ) -> storage::Result<RowCell<'a>> {
        self.column_cell(row, column_id, scratch)
            .map(|cell| cell.unwrap_or(RowCell::Missing))
            .map_err(|error| anyhow::Error::new(error).into())
    }

    fn column_source(&self) -> Option<&dyn RowBlock> {
        Some(self)
    }

    fn with_column_reader(&self, column_id: i64, read: &mut dyn FnMut(&mut dyn ColumnReader)) {
        let mut reader = SplitColumnReader {
            view: self,
            column: self.find_column(column_id),
            prepared: None,
        };
        read(&mut reader);
    }

    fn cell_with_reader<'a>(
        &'a self,
        row: usize,
        _column_id: i64,
        reader: &'a mut dyn ColumnReader,
        scratch: &'a mut Vec<u8>,
    ) -> storage::Result<RowCell<'a>> {
        reader
            .cell(row, scratch)
            .map(|cell| cell.unwrap_or(RowCell::Missing))
    }

    fn encode_row(&self, row: usize, output: &mut Vec<u8>) -> storage::Result<()> {
        let result = (|| {
            let entry = self.row_entry(row)?;
            if !self.supports_row_view(entry) {
                return Err(invalid("row does not support direct cell reads"));
            }
            let mut buffer = RowV2MaterializationBuffer::default();
            let layout = self.prepare_row_for_entry(entry, &mut buffer)?;
            output.resize(layout.encoded_len, 0);
            SplitColumnsBlockView::encode_collected_row(&layout, output, &buffer.cells, self.body())
        })();
        result.map_err(|error| anyhow::Error::new(error).into())
    }
}

/// An inline value uses body-relative bounds. NULL has no bounds; an empty
/// value has equal bounds, and a missing field has no index entry.
#[derive(Clone, Copy)]
struct InlineCell {
    id: u32,
    value: Option<(u32, u32)>,
}

/// A projected index retains its own coverage snapshot. Missing entries are
/// known absent only within that snapshot; other IDs require a fallback scan.
enum InlineIndex {
    Full(Box<[InlineCell]>),
    Projected {
        columns: RequestedColumns,
        cells: Box<[InlineCell]>,
    },
}

impl InlineIndex {
    fn cells(&self) -> &[InlineCell] {
        match self {
            Self::Full(cells) | Self::Projected { cells, .. } => cells,
        }
    }

    fn covers(&self, column_id: u32) -> bool {
        match self {
            Self::Full(_) => true,
            Self::Projected { columns, .. } => {
                columns.ids().binary_search(&i64::from(column_id)).is_ok()
            }
        }
    }
}

/// One retained row's lazy inline index. Selected-column reads leave it empty.
/// Sorted IDs support arbitrary projection order after its first inline read.
struct SplitIndexedRow {
    block: Arc<SplitColumnsBlockView>,
    row: usize,
    requested_columns: OnceLock<RequestedColumns>,
    inline_index: OnceLock<std::result::Result<InlineIndex, Box<Error>>>,
}

impl SplitIndexedRow {
    fn inline_cell(&self, column_id: u32) -> storage::Result<RowCell<'_>> {
        let index = self.inline_index().map_err(anyhow::Error::new)?;
        let cells = index.cells();
        let cell = match cells.binary_search_by_key(&column_id, |cell| cell.id) {
            Ok(index) => Some(cells[index]),
            Err(_) if index.covers(column_id) => None,
            Err(_) => self
                .find_inline_cell(column_id)
                .map_err(anyhow::Error::new)?,
        };
        let Some(cell) = cell else {
            return Ok(RowCell::Missing);
        };
        match cell.value {
            None => Ok(RowCell::Null),
            Some((start, end)) => self
                .block
                .body()
                .get(start as usize..end as usize)
                .map(RowCell::Value)
                .ok_or_else(|| {
                    anyhow::Error::new(invalid("inline cell bounds are invalid")).into()
                }),
        }
    }

    /// All lookup paths validate the complete record, including unrequested
    /// fields and IDs that would duplicate a selected column.
    fn visit_inline_cells(
        &self,
        mut cursor: SparseRowCursor<'_>,
        mut visit: impl FnMut(InlineCell),
    ) -> Result<()> {
        let directory = self.block.column_directory();
        while let Some(cell) = cursor.next_cell()? {
            if directory.ids.binary_search(&cell.id).is_ok() {
                return Err(invalid("row record duplicates an implicit column"));
            }
            let value = match (cell.state, cell.value) {
                (RowV2CellState::Null, MaterializedValue::None) => None,
                (RowV2CellState::Value, MaterializedValue::Contiguous { start, end }) => Some((
                    u32::try_from(start).map_err(|_| invalid_file_size())?,
                    u32::try_from(end).map_err(|_| invalid_file_size())?,
                )),
                _ => return Err(invalid("inline row cell has an invalid representation")),
            };
            visit(InlineCell { id: cell.id, value });
        }
        Ok(())
    }

    fn decode_inline_index(&self) -> Result<InlineIndex> {
        let (cursor, _) = self.block.sparse_row_cursor(self.row, None)?;
        let index = if let Some(columns) = self.requested_columns.get().cloned() {
            let ids = columns.ids();
            let mut next_requested = 0;
            let mut cells = Vec::with_capacity(cursor.remaining.min(ids.len()).min(64));
            self.visit_inline_cells(cursor, |cell| {
                let id = i64::from(cell.id);
                while next_requested < ids.len() && ids[next_requested] < id {
                    next_requested += 1;
                }
                if ids.get(next_requested) == Some(&id) {
                    cells.push(cell);
                    next_requested += 1;
                }
            })?;
            InlineIndex::Projected {
                columns,
                cells: cells.into_boxed_slice(),
            }
        } else {
            let mut cells = Vec::with_capacity(cursor.remaining.min(64));
            self.visit_inline_cells(cursor, |cell| cells.push(cell))?;
            InlineIndex::Full(cells.into_boxed_slice())
        };
        #[cfg(test)]
        {
            self.block
                .read_counts
                .inline_index_builds
                .fetch_add(1, Ordering::Relaxed);
            self.block
                .read_counts
                .inline_index_entries
                .fetch_add(index.cells().len(), Ordering::Relaxed);
        }
        Ok(index)
    }

    fn inline_index(&self) -> Result<&InlineIndex> {
        self.inline_index
            .get_or_init(|| self.decode_inline_index().map_err(Box::new))
            .as_ref()
            .map_err(|error| (**error).clone())
    }

    fn find_inline_cell(&self, column_id: u32) -> Result<Option<InlineCell>> {
        #[cfg(test)]
        self.block
            .read_counts
            .inline_fallback_scans
            .fetch_add(1, Ordering::Relaxed);
        let (cursor, _) = self.block.sparse_row_cursor(self.row, None)?;
        let mut found = None;
        self.visit_inline_cells(cursor, |cell| {
            if cell.id == column_id {
                found = Some(cell);
            }
        })?;
        Ok(found)
    }
}

impl RowBlock for SplitIndexedRow {
    fn set_requested_columns(&self, row: usize, columns: &RequestedColumns) {
        if row == self.row && self.inline_index.get().is_none() {
            // Registering a hint never parses inline records or classifies
            // columns. Racing first reads may initialize either a full index
            // or one immutable projection; both retain arbitrary-ID reads.
            self.requested_columns.get_or_init(|| columns.clone());
        }
    }

    fn cell<'a>(
        &'a self,
        row: usize,
        column_id: i64,
        scratch: &'a mut Vec<u8>,
    ) -> storage::Result<RowCell<'a>> {
        if row != self.row {
            return Err(anyhow::Error::new(invalid("inline index belongs to another row")).into());
        }
        let Ok(column_id) = u32::try_from(column_id) else {
            return Ok(RowCell::Missing);
        };
        if self.block.has_implicit_columns() {
            if let Some(cell) = self
                .block
                .column_cell(row, i64::from(column_id), scratch)
                .map_err(anyhow::Error::new)?
            {
                return Ok(cell);
            }
        }
        self.inline_cell(column_id)
    }

    fn column_source(&self) -> Option<&dyn RowBlock> {
        Some(self.block.as_ref())
    }

    fn cell_with_reader<'a>(
        &'a self,
        row: usize,
        column_id: i64,
        reader: &'a mut dyn ColumnReader,
        scratch: &'a mut Vec<u8>,
    ) -> storage::Result<RowCell<'a>> {
        if row != self.row {
            return Err(anyhow::Error::new(invalid("inline index belongs to another row")).into());
        }
        if let Some(cell) = reader.cell(row, scratch)? {
            return Ok(cell);
        }
        let Ok(column_id) = u32::try_from(column_id) else {
            return Ok(RowCell::Missing);
        };
        self.inline_cell(column_id)
    }

    fn encode_row(&self, row: usize, output: &mut Vec<u8>) -> storage::Result<()> {
        if row != self.row {
            return Err(anyhow::Error::new(invalid("inline index belongs to another row")).into());
        }
        self.block.encode_row(row, output)
    }
}

fn decode_var_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
    let mut value = 0u32;
    for shift in (0..35).step_by(7) {
        let byte = *bytes
            .get(*cursor)
            .ok_or_else(|| invalid("varint is truncated"))?;
        *cursor += 1;
        if shift == 28 && byte & 0xf0 != 0 {
            return Err(invalid("varint overflows u32"));
        }
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            if shift != 0 && byte == 0 {
                return Err(invalid("varint is not canonical"));
            }
            return Ok(value);
        }
    }
    Err(invalid("varint is too long"))
}

fn decode_var_u64(bytes: &[u8], cursor: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    for shift in (0..70).step_by(7) {
        let byte = *bytes
            .get(*cursor)
            .ok_or_else(|| invalid("varint is truncated"))?;
        *cursor += 1;
        if shift == 63 && byte & 0x7e != 0 {
            return Err(invalid("varint overflows u64"));
        }
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            if shift != 0 && byte == 0 {
                return Err(invalid("varint is not canonical"));
            }
            return Ok(value);
        }
    }
    Err(invalid("varint is too long"))
}

pub(super) fn put_var_u32(output: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        output.push((value as u8) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

fn write_width(output: &mut [u8], offset: usize, value: u32, width: usize) -> Result<()> {
    let end = offset.checked_add(width).ok_or_else(invalid_file_size)?;
    let target = output.get_mut(offset..end).ok_or_else(invalid_file_size)?;
    match width {
        1 => target[0] = u8::try_from(value).map_err(|_| Error::InvalidFileSize)?,
        2 => LittleEndian::write_u16(
            target,
            u16::try_from(value).map_err(|_| Error::InvalidFileSize)?,
        ),
        4 => LittleEndian::write_u32(target, value),
        _ => return Err(invalid("unsupported RowV2 output width")),
    }
    Ok(())
}

fn decode_dictionary_value_range(
    bytes: &[u8],
    value_count: usize,
    rank: usize,
) -> Result<(usize, usize)> {
    if rank >= value_count {
        return Err(invalid("dictionary header or rank is invalid"));
    }
    DictionaryHeader::parse(bytes, value_count)?.value_range(bytes, rank)
}

/// Validated immutable dictionary sections. Row indexes and selected value
/// offsets remain checked on access by both full-row and direct-cell readers.
#[derive(Debug)]
struct DictionaryHeader {
    dictionary_count: usize,
    value_count: usize,
    id_bits: usize,
    offsets_start: usize,
    offset_width: usize,
    fixed_width: usize,
    values_start: usize,
    values_end: usize,
}

impl DictionaryHeader {
    #[inline(always)]
    fn parse(bytes: &[u8], value_count: usize) -> Result<Self> {
        if bytes.len() < DICTIONARY_HEADER_LEN {
            return Err(invalid("dictionary header is truncated"));
        }
        let dictionary_count = LittleEndian::read_u16(bytes) as usize;
        let id_bits = dictionary_id_bits(dictionary_count)
            .ok_or_else(|| invalid("dictionary count is invalid"))?;
        if dictionary_count > value_count {
            return Err(invalid("dictionary count exceeds value count"));
        }
        let offset_width = match bytes[2] {
            DICTIONARY_LAYOUT_FLAG => 0,
            value if value == (DICTIONARY_LAYOUT_FLAG | 2) => 2,
            value if value == (DICTIONARY_LAYOUT_FLAG | 4) => 4,
            _ => return Err(invalid("dictionary layout is invalid")),
        };
        let ids_len =
            dictionary_ids_len(value_count, dictionary_count).ok_or_else(invalid_file_size)?;
        let offsets_start = DICTIONARY_HEADER_LEN
            .checked_add(ids_len)
            .ok_or_else(invalid_file_size)?;
        let values_start = offsets_start
            .checked_add(
                dictionary_count
                    .checked_mul(offset_width)
                    .ok_or_else(invalid_file_size)?,
            )
            .ok_or_else(invalid_file_size)?;
        let values_len = bytes
            .len()
            .checked_sub(values_start)
            .ok_or_else(invalid_file_size)?;
        // Unused high bits of the final ID byte have no semantic meaning.
        // Writers zero them; readers only inspect the selected ID's bits.
        let fixed_width = if offset_width == 0 {
            if values_len % dictionary_count != 0 {
                return Err(invalid("fixed dictionary payload length is invalid"));
            }
            values_len / dictionary_count
        } else {
            let end = read_packed_at(
                &bytes[offsets_start..values_start],
                dictionary_count - 1,
                offset_width,
            )?;
            if end != values_len as u64 {
                return Err(invalid("dictionary payload length is invalid"));
            }
            0
        };
        Ok(Self {
            dictionary_count,
            value_count,
            id_bits,
            offsets_start,
            offset_width,
            fixed_width,
            values_start,
            values_end: bytes.len(),
        })
    }

    #[inline(always)]
    fn value_range(&self, bytes: &[u8], rank: usize) -> Result<(usize, usize)> {
        if rank >= self.value_count || bytes.len() != self.values_end {
            return Err(invalid("dictionary rank or payload length is invalid"));
        }
        // Parsing checked the complete ID stream; rank is within that stream.
        let bit_start = rank * self.id_bits;
        let shift = bit_start % 8;
        let byte_start = DICTIONARY_HEADER_LEN + bit_start / 8;
        let byte_count = (shift + self.id_bits).div_ceil(8);
        let byte_end = byte_start + byte_count;
        if byte_end > self.offsets_start {
            return Err(invalid("dictionary ID is truncated"));
        }
        // An ID occupies at most 16 bits and starts at any bit within a byte.
        // Spell out the bounded loads so this cell path needs no general loop.
        let packed = match bytes
            .get(byte_start..byte_end)
            .ok_or_else(invalid_file_size)?
        {
            [] => 0,
            [first] => u32::from(*first),
            [first, second] => u32::from(u16::from_le_bytes([*first, *second])),
            [first, second, third] => {
                u32::from(u16::from_le_bytes([*first, *second])) | (u32::from(*third) << 16)
            }
            _ => return Err(invalid("dictionary ID width is invalid")),
        };
        let dictionary_index = ((packed >> shift) & ((1u32 << self.id_bits) - 1)) as usize;
        if dictionary_index >= self.dictionary_count {
            return Err(invalid("dictionary index is out of range"));
        }
        let (start, end) = if self.offset_width == 0 {
            let start = dictionary_index * self.fixed_width;
            (start, start + self.fixed_width)
        } else {
            let offsets = &bytes[self.offsets_start..self.values_start];
            let start = if dictionary_index == 0 {
                0
            } else {
                read_packed_at(offsets, dictionary_index - 1, self.offset_width)? as usize
            };
            let end = read_packed_at(offsets, dictionary_index, self.offset_width)? as usize;
            (start, end)
        };
        if start > end || end > self.values_end - self.values_start {
            return Err(invalid("dictionary value range is invalid"));
        }
        Ok((self.values_start + start, self.values_start + end))
    }
}

#[cfg(test)]
mod dictionary_tests {
    use super::*;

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
}

#[cfg(test)]
mod directory_tests {
    use tidb_query_datatype::{
        codec::{
            data_type::ScalarValue,
            row::v2::encoder_for_test::{Column, RowEncoder},
            table::encode_row_key,
        },
        expr::EvalContext,
    };

    use super::*;
    use crate::table::sstable::{
        BlockBuilder, split_columns_block_builder::SplitColumnsBlockBuilder,
    };

    fn mixed_block() -> (Vec<u8>, Vec<Vec<u8>>) {
        let mut builder = SplitColumnsBlockBuilder::new();
        builder.force_implicit_columns_for_test(&[1, 2, 3, 4, 6]);
        let mut rows = Vec::new();
        for row in 0..96usize {
            let mut columns = vec![
                Column::new(1, ScalarValue::Bytes(Some(vec![row as u8; 300]))),
                Column::new(2, ScalarValue::Bytes(Some(b"tiny".to_vec()))),
                Column::new(3, ScalarValue::Bytes(Some(vec![row as u8; row % 17 + 1]))),
                Column::new(
                    5,
                    ScalarValue::Bytes(Some(format!("inline-{row}").into_bytes())),
                ),
                Column::new(6, ScalarValue::Bytes(None)),
            ];
            match row % 3 {
                0 => columns.push(Column::new(4, ScalarValue::Bytes(Some(vec![row as u8])))),
                1 => columns.push(Column::new(4, ScalarValue::Bytes(None))),
                _ => {}
            }
            let mut value = Vec::new();
            value
                .write_row(&mut EvalContext::default(), columns)
                .unwrap();
            let encoded = Value::encode_buf(0, &[], row as u64 + 1, &value);
            builder.add_entry(
                &encode_row_key(42, row as i64),
                Value::decode(&encoded),
                None,
            );
            rows.push(value);
        }
        builder
            .prepare_finish(crate::table::NO_COMPRESSION, 0, usize::MAX)
            .unwrap();
        let mut body = Vec::new();
        builder.finish_into(&mut body).unwrap();
        (body, rows)
    }

    #[test]
    fn shared_directory_is_prepared_on_open_and_serves_full_and_projected_reads() {
        let (body, rows) = mixed_block();
        let view = Arc::new(SplitColumnsBlockView::open(Bytes::from(body)).unwrap());
        let entry = view.row_entry(0).unwrap();
        assert_eq!(view.row_summary(entry).unwrap().logical_len, rows[0].len());
        assert_eq!(&*view.column_directory.ids, &[1, 2, 3, 4, 6]);

        // Concurrent readers share the directory prepared when the block opened.
        let barrier = std::sync::Barrier::new(4);
        std::thread::scope(|scope| {
            let readers: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        barrier.wait();
                        let reader = view.clone();
                        assert_eq!(
                            reader.column_cell(0, 2, &mut Vec::new()).unwrap(),
                            Some(RowCell::Value(b"tiny"))
                        );
                        reader.column_directory().entries.as_ptr() as usize
                    })
                })
                .collect();
            let addresses: Vec<_> = readers.into_iter().map(|r| r.join().unwrap()).collect();
            assert!(addresses.windows(2).all(|pair| pair[0] == pair[1]));
        });

        let first = view.clone();
        let directory = view.column_directory();
        assert_eq!(&*directory.ids, &[1, 2, 3, 4, 6]);
        assert_eq!(
            directory.entries[0].value_encoding(),
            RowV2ColumnValueEncoding::FixedWidth
        );
        assert_eq!(directory.entries[0].value_len_or_width, 300);
        assert_eq!(
            directory.entries[1].value_encoding(),
            RowV2ColumnValueEncoding::Constant
        );
        assert!(view.mode_section_1.start <= directory.entries[1].value_start as usize);
        assert!((directory.entries[1].value_start as usize) < view.mode_section_1.end);
        assert_eq!(
            directory.entries[3].state_encoding(),
            RowV2ColumnStateEncoding::Bitmaps
        );
        assert_eq!(
            directory.entries[4].state_encoding(),
            RowV2ColumnStateEncoding::AllNull
        );
        let second = view.clone();
        assert!(std::ptr::eq(directory, second.column_directory()));

        // Cross rank checkpoints, then seek backwards with a fresh row decoder.
        let mut buffer = RowV2MaterializationBuffer::default();
        let mut scratch = Vec::new();
        for row in [0usize, 63, 64, 95, 1] {
            let RowValue::Columns(projected) = first.row_value(row, rows[row].len()).unwrap()
            else {
                panic!("expected column-backed row");
            };
            assert_eq!(
                projected.cell(2, &mut scratch).unwrap(),
                RowCell::Value(b"tiny")
            );
            let value = [row as u8];
            let expected = match row % 3 {
                0 => RowCell::Value(&value),
                1 => RowCell::Null,
                _ => RowCell::Missing,
            };
            assert_eq!(projected.cell(4, &mut scratch).unwrap(), expected);
            assert_eq!(
                RowValue::Columns(projected).try_as_bytes().unwrap(),
                rows[row]
            );
            buffer.invalidate_column_cache();
            view.materialize_row_for_entry(view.row_entry(row).unwrap(), &mut buffer)
                .unwrap();
            assert_eq!(buffer.value(), rows[row]);
            assert!(std::ptr::eq(directory, view.column_directory()));
        }
    }

    #[test]
    fn shared_directory_keeps_fixed_width_payload_errors_lazy() {
        let (mut body, rows) = mixed_block();
        let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&body)).unwrap();
        let layout = view.implicit_column_layout().unwrap();
        let mut cursor = view.mode_section_1.start + layout.directory_start;
        assert_eq!(decode_var_u32(&body, &mut cursor).unwrap(), 1);
        let tag = body[cursor];
        cursor += 1;
        assert_ne!(tag & COLUMN_HAS_AUX, 0);
        assert_eq!(decode_var_u32(&body, &mut cursor).unwrap(), 96);
        let width_start = cursor;
        assert_eq!(decode_var_u32(&body, &mut cursor).unwrap(), 300);
        let mut invalid_width = Vec::new();
        put_var_u32(&mut invalid_width, 301);
        body[width_start..cursor].copy_from_slice(&invalid_width);

        let view = Arc::new(SplitColumnsBlockView::open(Bytes::from(body)).unwrap());
        let block = view.clone();
        let RowValue::Columns(row) = block.row_value(0, rows[0].len()).unwrap() else {
            panic!("expected column-backed row");
        };
        let mut scratch = Vec::new();
        assert_eq!(row.cell(2, &mut scratch).unwrap(), RowCell::Value(b"tiny"));
        row.cell(1, &mut scratch).unwrap_err();
        let mut buffer = RowV2MaterializationBuffer::default();
        assert!(
            view.materialize_row_for_entry(view.row_entry(0).unwrap(), &mut buffer)
                .is_err()
        );
        // The cached error bit must not poison unrelated columns or requests.
        let second = view;
        assert_eq!(
            second.column_cell(1, 2, &mut scratch).unwrap(),
            Some(RowCell::Value(b"tiny"))
        );
    }

    #[test]
    fn open_rejects_invalid_column_directory_and_oversized_hybrid() {
        let (body, _) = mixed_block();
        let view = SplitColumnsBlockView::open(Bytes::copy_from_slice(&body)).unwrap();
        let mut corrupted = body.clone();
        let first_id =
            view.mode_section_1.start + view.implicit_column_layout().unwrap().directory_start;
        corrupted[first_id] = 0;
        let error = SplitColumnsBlockView::open(Bytes::from(corrupted)).unwrap_err();
        assert!(error.to_string().contains("column id delta is zero"));

        let mut oversized = body;
        LittleEndian::write_u32(
            &mut oversized[HEADER_ROW_COUNT_OFFSET..],
            u16::MAX as u32 + 1,
        );
        let error = SplitColumnsBlockView::open(Bytes::from(oversized)).unwrap_err();
        assert!(error.to_string().contains("row count is out of range"));
    }
}
