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

//! SplitColumnsBlock wire primitives shared by the block builder and view.
//!
//! Column values retain row order. Variable column values use cumulative ends
//! in byte planes; key and raw-value streams use lengths with 64-entry end
//! checkpoints. Dictionaries store packed IDs before optional offsets and
//! values. These helpers encode supplied layouts; block admission and column
//! selection belong to the builder.

use std::{collections::BTreeMap, convert::TryFrom};

use byteorder::{ByteOrder, LittleEndian};

use self::{
    RowV2CellState as CellState, RowV2ColumnStateEncoding as StateEncoding,
    RowV2ColumnValueEncoding as ValueEncoding,
};
use crate::table::{BIT_BLOB_REF, BIT_DELETE, BIT_HAS_OLD_VERSION, Error, Result};

pub(super) const SPLIT_COLUMNS_BLOCK_MAGIC: &[u8; 4] = b"SPLT";

pub(super) const HEADER_LEN: usize = 70;
pub(super) const RANK_CHECKPOINT_STRIDE: usize = 64;
pub(super) const END_CHECKPOINT_STRIDE: usize = 64;
// Rank entries contain cumulative RawValue ordinals, BlobRef ordinals, and
// old-version counts. Integrity follows the outer SST block-checksum contract,
// matching Block V1.
pub(super) const ROW_RANK_ENTRY_LEN: usize = 3 * std::mem::size_of::<u32>();
pub(super) const COLUMN_RANK_ENTRY_LEN: usize = std::mem::size_of::<u32>();
pub(super) const BLOB_REF_WIRE_LEN: usize = 20;
/// Shared builder admission and reconstructed-row size bound.
pub(super) const MAX_COLUMNIZED_INPUT_BYTES: usize = 8 * 1024 * 1024;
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

pub(super) const ROW_TAG_KIND_MASK: u8 = 0b0000_0011;
pub(super) const ROW_TAG_HAS_OLD_VERSION: u8 = 1 << 2;
pub(super) const ROW_TAG_KNOWN_BITS: u8 = ROW_TAG_KIND_MASK | ROW_TAG_HAS_OLD_VERSION;

pub(super) const COLUMN_STATE_MASK: u8 = 0b0000_0011;
pub(super) const COLUMN_VALUE_MASK: u8 = 0b0001_1100;
pub(super) const COLUMN_VALUE_SHIFT: u8 = 2;
pub(super) const COLUMN_INLINE_VALUE: u8 = 1 << 5;
pub(super) const COLUMN_HAS_AUX: u8 = 1 << 6;
pub(super) const COLUMN_KNOWN_TAG_BITS: u8 =
    COLUMN_STATE_MASK | COLUMN_VALUE_MASK | COLUMN_INLINE_VALUE | COLUMN_HAS_AUX;

/// Appends cumulative raw-row, blob-row and old-version counts.
pub(super) fn append_row_rank_checkpoint(output: &mut Vec<u8>, ranks: [u32; 3]) {
    for rank in ranks {
        output.extend_from_slice(&rank.to_le_bytes());
    }
}

/// Appends the number of stored values preceding a bitmap checkpoint.
pub(super) fn append_column_rank_checkpoint(output: &mut Vec<u8>, rank: u32) {
    output.extend_from_slice(&rank.to_le_bytes());
}

/// Wire record kind; the row tag also carries the old-version flag.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum RecordKind {
    RawValue = 0,
    RowV2Columns = 1,
    Tombstone = 2,
    BlobRef = 3,
}

/// Wire body layout. Hybrid includes both inline and column-backed cells.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum BlockMode {
    Raw = 0,
    Hybrid = 4,
}

impl BlockMode {
    /// Decodes a supported tag without accepting retired encodings.
    pub(super) fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::Raw),
            4 => Some(Self::Hybrid),
            _ => None,
        }
    }
}

impl RecordKind {
    /// Decodes a supported tag without accepting retired encodings.
    pub(super) fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::RawValue),
            1 => Some(Self::RowV2Columns),
            2 => Some(Self::Tombstone),
            3 => Some(Self::BlobRef),
            _ => None,
        }
    }
}

/// Storage state; an absent field differs from explicit NULL and an empty
/// value.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum RowV2CellState {
    Absent = 0,
    Null = 1,
    Value = 2,
}

/// Wire representation of the per-row column states.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub(super) enum RowV2ColumnStateEncoding {
    AllValue = 0,
    AllNull = 1,
    Bitmaps = 2,
}

impl RowV2ColumnStateEncoding {
    /// Decodes a supported tag without accepting retired encodings.
    pub(super) fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::AllValue),
            1 => Some(Self::AllNull),
            2 => Some(Self::Bitmaps),
            _ => None,
        }
    }
}

/// Wire representation of a column's non-NULL values in physical row order.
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
    /// Decodes a supported tag without accepting retired encodings.
    pub(super) fn from_wire(value: u8) -> Option<Self> {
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

pub(super) fn invalid(reason: impl Into<String>) -> Error {
    Error::Other(format!("invalid SplitColumnsBlock: {}", reason.into()))
}

// Use this factory with `ok_or_else` on read hot paths. Eager `ok_or` leaves
// table::Error construction and destructor calls on successful reads in the
// release build, even though InvalidFileSize itself owns no allocation.
pub(super) fn invalid_file_size() -> Error {
    Error::InvalidFileSize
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

/// Returns the first supplied byte width that can represent the value.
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

/// Appends a little-endian integer whose width and range were selected by the
/// builder.
pub(super) fn put_packed(output: &mut Vec<u8>, value: u64, width: usize) {
    match width {
        1 => output.push(value as u8),
        2 => output.extend_from_slice(&(value as u16).to_le_bytes()),
        4 => output.extend_from_slice(&(value as u32).to_le_bytes()),
        8 => output.extend_from_slice(&value.to_le_bytes()),
        _ => unreachable!(),
    }
}

/// Reads one little-endian word from a packed integer stream.
pub(super) fn read_packed_at(bytes: &[u8], index: usize, width: usize) -> Result<u64> {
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

/// Reads one integer from an exactly sized stream of byte planes.
pub(super) fn read_byte_plane_packed_at(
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
pub(super) fn read_column_value_end(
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
pub(super) fn read_end_range(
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

/// Reads a canonical unsigned LEB128 integer and advances the cursor.
pub(super) fn decode_var_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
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

/// Reads a canonical unsigned LEB128 integer and advances the cursor.
pub(super) fn decode_var_u64(bytes: &[u8], cursor: &mut usize) -> Result<u64> {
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

/// Appends a canonical unsigned LEB128 integer.
pub(super) fn put_var_u32(output: &mut Vec<u8>, mut value: u32) {
    while value >= 0x80 {
        output.push((value as u8) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

/// Locates a selected stored value in a packed dictionary payload.
pub(super) fn decode_dictionary_value_range(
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
pub(super) struct DictionaryHeader {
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
    pub(super) fn parse(bytes: &[u8], value_count: usize) -> Result<Self> {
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
    pub(super) fn value_range(&self, bytes: &[u8], rank: usize) -> Result<(usize, usize)> {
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

/// A present cell in the original row buffer; IDs must be positive and sorted.
#[derive(Clone, Copy, Debug)]
pub(super) struct CellSpan {
    pub(super) id: u32,
    pub(super) state: CellState,
    pub(super) value_start: u32,
    pub(super) value_len: u32,
}
/// Already selected column values for the referenced Hybrid comparison layout.
pub(super) struct HybridColumnInput<'a> {
    pub(super) layout: ColumnEncodingLayout,
    pub(super) values: Vec<&'a [u8]>,
}

impl CellSpan {
    /// Borrows this cell from its original row buffer.
    pub(super) fn value<'a>(&self, row: &'a [u8]) -> Result<&'a [u8]> {
        let start = self.value_start as usize;
        let end = start
            .checked_add(self.value_len as usize)
            .ok_or(Error::InvalidFileSize)?;
        row.get(start..end).ok_or(Error::InvalidFileSize)
    }
}

/// Exact stream sizes and tags supplied by the builder after layout selection.
#[derive(Clone, Copy, Debug)]
pub(super) struct ColumnEncodingLayout {
    pub(super) state_encoding: StateEncoding,
    pub(super) value_encoding: ValueEncoding,
    pub(super) value_count: u32,
    pub(super) aux: u32,
    pub(super) state_len: usize,
    pub(super) ranks_len: usize,
    pub(super) values_len: usize,
    pub(super) inline_value_len: Option<usize>,
}

/// Selected payload representation and its exact encoded extent.
#[derive(Clone, Copy, Debug)]
pub(super) struct ColumnValueLayout {
    pub(super) encoding: ValueEncoding,
    pub(super) aux: u32,
    pub(super) values_len: usize,
}

// Column candidates have already passed the builder's admission checks: at most
// u16::MAX rows and MAX_COLUMNIZED_INPUT_BYTES of validated RowV2 input. Value
// statistics and per-row metadata remain bounded by those limits during
// encoding.
impl ColumnValueLayout {
    /// Returns the payload size plus its encoded length and optional auxiliary
    /// word.
    pub(super) fn serialized_cost(self) -> Option<usize> {
        let values_len = u32::try_from(self.values_len).ok()?;
        let mut cost = self.values_len + var_u32_len(values_len);
        if self.aux != 0 {
            cost += var_u32_len(self.aux);
        }
        Some(cost)
    }
}

pub(super) const HYBRID_SHORT_EXTERNAL_ORDINALS: usize =
    (HYBRID_EXTERNAL_ESCAPE_TOKEN - HYBRID_EXTERNAL_BASE_TOKEN) as usize;

/// Owned encoded streams ready to append to the directory and column area.
#[derive(Debug)]
pub(super) struct EncodedColumn {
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

/// Encodes value/NULL bitmaps and value ranks; uniform states omit both
/// streams.
pub(super) fn encode_states(
    states: &[CellState],
) -> Result<(StateEncoding, Vec<u8>, Vec<u8>, u32)> {
    let state_count = u32::try_from(states.len()).map_err(|_| Error::InvalidFileSize)?;
    if states.iter().all(|state| *state == CellState::Value) {
        return Ok((StateEncoding::AllValue, Vec::new(), Vec::new(), state_count));
    }
    if states.iter().all(|state| *state == CellState::Null) {
        return Ok((StateEncoding::AllNull, Vec::new(), Vec::new(), 0));
    }
    let bitmap_bytes = states.len().div_ceil(8);
    let mut state_bits = vec![0u8; bitmap_bytes * 2];
    let checkpoint_count = states.len().div_ceil(RANK_CHECKPOINT_STRIDE);
    let rank_capacity = checkpoint_count * COLUMN_RANK_ENTRY_LEN;
    let mut ranks = Vec::with_capacity(rank_capacity);
    let mut value_count = 0u32;
    for (row, state) in states.iter().enumerate() {
        if row % RANK_CHECKPOINT_STRIDE == 0 {
            append_column_rank_checkpoint(&mut ranks, value_count);
        }
        match state {
            CellState::Value => {
                state_bits[row / 8] |= 1 << (row % 8);
                value_count += 1;
            }
            CellState::Null => state_bits[bitmap_bytes + row / 8] |= 1 << (row % 8),
            CellState::Absent => {}
        }
    }
    Ok((StateEncoding::Bitmaps, state_bits, ranks, value_count))
}

fn packed_width_max(width: usize) -> Result<u64> {
    match width {
        1..=7 => Ok((1u64 << (width * 8)) - 1),
        8 => Ok(u64::MAX),
        _ => Err(Error::InvalidFileSize),
    }
}

/// Appends fixed-width integers grouped by byte position.
pub(super) fn encode_byte_planes(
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

/// Encodes lengths with cumulative ends at every 64th entry for bounded lookup.
pub(super) fn encode_bounded_ends_byte_planes(
    output: &mut Vec<u8>,
    ends: &[u32],
    width: usize,
) -> Result<()> {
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

/// Encodes raw-value lengths with cumulative ends at every 64th entry.
pub(super) fn encode_value_ends_byte_planes(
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
pub(super) fn encode_cumulative_value_ends_byte_planes(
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

/// Encodes a supplied fixed-width or cumulative-offset layout without selecting
/// it.
pub(super) fn encode_base_values(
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

/// Selects the dictionary-end width; equal-width entries need no offsets.
pub(super) fn dictionary_offset_width(dictionary_bytes: usize, fixed_width: bool) -> usize {
    if fixed_width {
        0
    } else if dictionary_bytes <= u16::MAX as usize {
        2
    } else {
        4
    }
}

/// Returns the exact header, packed-ID, offset and dictionary-payload size.
pub(super) fn dictionary_encoded_len(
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

/// Encodes sorted dictionary entries and row-ordered IDs into the expected
/// size.
pub(super) fn encode_dictionary_values(values: &[&[u8]], values_len: usize) -> Option<Vec<u8>> {
    let mut dictionary = BTreeMap::<&[u8], u16>::new();
    for value in values {
        dictionary.entry(*value).or_insert(0);
    }
    let dictionary_count = u16::try_from(dictionary.len()).ok()?;
    let id_bits = dictionary_id_bits(dictionary.len())?;
    for (index, dictionary_index) in dictionary.values_mut().enumerate() {
        *dictionary_index = index as u16;
    }
    let dictionary_bytes = dictionary.keys().map(|value| value.len()).sum();
    let first_width = values.first()?.len();
    let fixed_width = dictionary.keys().all(|value| value.len() == first_width);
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
        packed |= u32::from(*dictionary.get(value)?) << pending_bits;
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

/// Encodes one selected column and checks its streams against the supplied
/// layout.
pub(super) fn encode_column(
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
/// Exact directory and area extents, tracked separately for size calculation.
#[derive(Clone, Copy, Default)]
pub(super) struct ColumnSerializedSizes {
    pub(super) directory: usize,
    pub(super) column_area: usize,
}

impl ColumnSerializedSizes {
    pub(super) fn add(&mut self, other: Self) -> Result<()> {
        add_size(&mut self.directory, other.directory)?;
        add_size(&mut self.column_area, other.column_area)
    }

    pub(super) fn replace(&mut self, old: Self, new: Self) -> Result<()> {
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

    pub(super) fn scaled(self, count: usize) -> Result<Self> {
        Ok(Self {
            directory: self
                .directory
                .checked_mul(count)
                .ok_or(Error::InvalidFileSize)?,
            column_area: self
                .column_area
                .checked_mul(count)
                .ok_or(Error::InvalidFileSize)?,
        })
    }
}
/// Returns the serialized length of a canonical unsigned LEB128 integer.
pub(super) fn var_u32_len(value: u32) -> usize {
    match value {
        0..=0x7f => 1,
        0x80..=0x3fff => 2,
        0x4000..=0x1f_ffff => 3,
        0x20_0000..=0x0fff_ffff => 4,
        _ => 5,
    }
}

/// Returns the serialized length of a canonical unsigned LEB128 integer.
pub(super) fn var_u64_len(value: u64) -> usize {
    let bits = 64 - value.leading_zeros() as usize;
    bits.max(1).div_ceil(7)
}

/// Appends a canonical unsigned LEB128 integer.
pub(super) fn put_var_u64(output: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        output.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    output.push(value as u8);
}

/// Sizes sorted present cells; missing cells must be omitted by the caller.
pub(super) fn sparse_record_len(cells: &[CellSpan]) -> Result<usize> {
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

/// Sizes an inline value including its short or extended length token.
pub(super) fn hybrid_inline_value_len(value_len: usize) -> Result<usize> {
    let mut size = value_len.checked_add(1).ok_or(Error::InvalidFileSize)?;
    if value_len > usize::from(HYBRID_INLINE_MAX_LEN) {
        let len = u32::try_from(value_len).map_err(|_| Error::InvalidFileSize)?;
        add_size(&mut size, var_u32_len(len))?;
    }
    Ok(size)
}

/// Sizes present cells in the referenced Hybrid comparison layout.
pub(super) fn hybrid_inline_record_len(cells: &[CellSpan]) -> Result<usize> {
    let count = u32::try_from(cells.len()).map_err(|_| Error::InvalidFileSize)?;
    let mut len = var_u32_len(count);
    let mut previous_id = 0u32;
    for cell in cells {
        let delta = cell
            .id
            .checked_sub(previous_id)
            .filter(|delta| *delta != 0)
            .ok_or(Error::InvalidFileSize)?;
        let tag = (u64::from(delta) << 1) | u64::from(cell.state == CellState::Null);
        add_size(&mut len, var_u64_len(tag))?;
        if cell.state == CellState::Value {
            add_size(&mut len, hybrid_inline_value_len(cell.value_len as usize)?)?;
        }
        previous_id = cell.id;
    }
    Ok(len)
}

/// Sizes row-order ordinal tokens for a bounded Hybrid block.
pub(super) fn hybrid_external_token_len(count: usize, constant: bool) -> Result<usize> {
    if constant {
        return Ok(count);
    }
    let short_count = count.min(HYBRID_SHORT_EXTERNAL_ORDINALS);
    let two_byte_ordinal_count = count
        .min(1 << 14)
        .saturating_sub(HYBRID_SHORT_EXTERNAL_ORDINALS);
    let three_byte_ordinal_count = count.saturating_sub(1 << 14);
    checked_sum(&[
        short_count,
        two_byte_ordinal_count
            .checked_mul(3)
            .ok_or(Error::InvalidFileSize)?,
        three_byte_ordinal_count
            .checked_mul(4)
            .ok_or(Error::InvalidFileSize)?,
    ])
}

/// Appends sorted present cells as ID deltas, NULL bits, lengths and values.
pub(super) fn append_sparse_record(
    output: &mut Vec<u8>,
    value: &[u8],
    cells: &[CellSpan],
) -> Result<()> {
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

/// Appends the referenced comparison layout using the caller's selected
/// columns.
pub(super) fn append_hybrid_record<'a>(
    output: &mut Vec<u8>,
    row: &'a [u8],
    cells: &[CellSpan],
    columns: &mut BTreeMap<u32, HybridColumnInput<'a>>,
) -> Result<()> {
    put_var_u32(
        output,
        u32::try_from(cells.len()).map_err(|_| Error::InvalidFileSize)?,
    );
    let mut previous_id = 0u32;
    for cell in cells {
        let delta = cell
            .id
            .checked_sub(previous_id)
            .filter(|delta| *delta != 0)
            .ok_or(Error::InvalidFileSize)?;
        let tag = (u64::from(delta) << 1) | u64::from(cell.state == CellState::Null);
        put_var_u64(output, tag);
        if cell.state == CellState::Value {
            let value = cell.value(row)?;
            if let Some(column) = columns.get_mut(&cell.id) {
                let ordinal = if column.layout.value_encoding == ValueEncoding::Constant {
                    0
                } else {
                    column.values.len()
                };
                if ordinal < HYBRID_SHORT_EXTERNAL_ORDINALS {
                    output.push(HYBRID_EXTERNAL_BASE_TOKEN + ordinal as u8);
                } else {
                    output.push(HYBRID_EXTERNAL_ESCAPE_TOKEN);
                    put_var_u32(
                        output,
                        u32::try_from(ordinal).map_err(|_| Error::InvalidFileSize)?,
                    );
                }
                column.values.push(value);
            } else if value.len() <= usize::from(HYBRID_INLINE_MAX_LEN) {
                output.push(value.len() as u8);
                output.extend_from_slice(value);
            } else {
                output.push(HYBRID_LONG_INLINE_TOKEN);
                put_var_u32(
                    output,
                    u32::try_from(value.len()).map_err(|_| Error::InvalidFileSize)?,
                );
                output.extend_from_slice(value);
            }
        }
        previous_id = cell.id;
    }
    Ok(())
}

/// Adds to a serialized size, rejecting overflow.
pub(super) fn add_size(size: &mut usize, amount: usize) -> Result<()> {
    *size = size.checked_add(amount).ok_or(Error::InvalidFileSize)?;
    Ok(())
}

/// Sizes column metadata and payload, excluding ID deltas and bitmap state.
pub(super) fn column_layout_sizes(layout: ColumnEncodingLayout) -> Result<ColumnSerializedSizes> {
    let mut sizes = ColumnSerializedSizes {
        directory: 1 + var_u32_len(layout.value_count),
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
        add_size(&mut sizes.directory, var_u32_len(values_len))?;
        add_size(&mut sizes.column_area, layout.values_len)?;
    }
    Ok(sizes)
}
/// Sizes bitmap bytes, rank checkpoints and their directory lengths.
pub(super) fn bitmap_state_sizes(row_count: usize) -> Result<ColumnSerializedSizes> {
    let state_len = row_count.div_ceil(8) * 2;
    let ranks_len = row_count.div_ceil(RANK_CHECKPOINT_STRIDE) * COLUMN_RANK_ENTRY_LEN;
    Ok(ColumnSerializedSizes {
        directory: var_u32_len(u32::try_from(state_len).map_err(|_| Error::InvalidFileSize)?)
            + var_u32_len(u32::try_from(ranks_len).map_err(|_| Error::InvalidFileSize)?),
        column_area: state_len + ranks_len,
    })
}
/// Packs the column count and row-end width into the Hybrid header parameter.
pub(super) fn hybrid_mode_parameter(column_count: usize, row_end_width: usize) -> Result<u32> {
    let count = u32::try_from(column_count).map_err(|_| Error::InvalidFileSize)?;
    let width = u32::try_from(row_end_width).map_err(|_| Error::InvalidFileSize)?;
    count
        .checked_mul(1 << 8)
        .and_then(|parameter| parameter.checked_add(width))
        .ok_or(Error::InvalidFileSize)
}
/// Sums serialized extents, rejecting overflow.
pub(super) fn checked_sum(values: &[usize]) -> Result<usize> {
    values.iter().try_fold(0usize, |sum, value| {
        sum.checked_add(*value).ok_or(Error::InvalidFileSize)
    })
}

/// Cumulative ordinals for sparse raw values, blob references and old versions.
#[derive(Default)]
pub(super) struct RowRanks {
    raw_rows: usize,
    blob_rows: usize,
    old_versions: usize,
}

impl RowRanks {
    pub(super) fn add(&mut self, kind: RecordKind, has_old_version: bool) -> Result<()> {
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

    pub(super) fn encode(&self, output: &mut Vec<u8>) -> Result<()> {
        let ranks = [
            u32::try_from(self.raw_rows).map_err(|_| Error::InvalidFileSize)?,
            u32::try_from(self.blob_rows).map_err(|_| Error::InvalidFileSize)?,
            u32::try_from(self.old_versions).map_err(|_| Error::InvalidFileSize)?,
        ];
        append_row_rank_checkpoint(output, ranks);
        Ok(())
    }
}

/// Appends sorted column entries and their state/rank/value streams.
pub(super) fn encode_column_run(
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

#[cfg(test)]
#[path = "tests/split_columns_encoding.rs"]
mod tests;
