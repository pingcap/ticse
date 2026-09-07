// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
// Modifications Copyright 2026 PingCAP, Inc.

//! Wire codec and lazy, allocation-free view of a SplitColumnsBlock body.
//!
//! The wire separates row metadata by access frequency. Key ends, version
//! deltas, logical value lengths, and record tags are fixed-width streams and
//! remain directly addressable. Old-version links, user metadata, and payload
//! ordinals are derived from sparse streams only when a selected row needs
//! them. Table-local variable column directories keep unrelated physical
//! tables from paying for each other's absent cells.

use std::convert::TryFrom;

use byteorder::{ByteOrder, LittleEndian};
use bytes::{Buf, Bytes};
use tidb_query_datatype::codec::row::v2::CODEC_VERSION as ROW_V2_VERSION;

use crate::table::{
    BIT_BLOB_REF, BIT_DELETE, BIT_HAS_OLD_VERSION, Error, InnerKey, Result, VALUE_VERSION_LEN,
};

pub(super) const SPLIT_COLUMNS_BLOCK_MAGIC: &[u8; 4] = b"SPLT";

pub(super) const HEADER_LEN: usize = 70;
pub(super) const RANK_CHECKPOINT_STRIDE: usize = 64;
const KEY_END_CHECKPOINT_STRIDE: usize = 64;
const VALUE_END_CHECKPOINT_STRIDE: usize = 64;
// Rank entries contain only locator payload. Integrity follows the outer SST
// block-checksum contract, matching Block V1.
pub(super) const ROW_RANK_ENTRY_LEN: usize = 3 * std::mem::size_of::<u32>();
pub(super) const COLUMN_RANK_ENTRY_LEN: usize = std::mem::size_of::<u32>();
pub(super) const BLOB_REF_WIRE_LEN: usize = 20;
pub(super) const MAX_COLUMNIZED_INPUT_BYTES: usize = 8 * 1024 * 1024;
pub(super) const MAX_COLUMN_STATE_CELLS: usize = 16 * 1024 * 1024;
const ROW_V2_HEADER_LEN: usize = 6;

pub(super) const HAS_COLUMNS_FLAG: u16 = 1 << 0;
pub(super) const HAS_BLOB_REFS_FLAG: u16 = 1 << 1;
pub(super) const HAS_OLD_VERSIONS_FLAG: u16 = 1 << 2;
pub(super) const HAS_USER_METAS_FLAG: u16 = 1 << 3;
pub(super) const KNOWN_FLAGS: u16 =
    HAS_COLUMNS_FLAG | HAS_BLOB_REFS_FLAG | HAS_OLD_VERSIONS_FLAG | HAS_USER_METAS_FLAG;
pub(super) const KNOWN_META_BITS: u8 = BIT_DELETE | BIT_HAS_OLD_VERSION | BIT_BLOB_REF;

pub(super) const HEADER_MAGIC_OFFSET: usize = 0;
pub(super) const HEADER_FLAGS_OFFSET: usize = 4;
pub(super) const HEADER_ROW_COUNT_OFFSET: usize = 6;
pub(super) const HEADER_TABLE_COUNT_OFFSET: usize = 10;
pub(super) const HEADER_COMMON_PREFIX_LEN_OFFSET: usize = 14;
pub(super) const HEADER_KEY_END_WIDTH_OFFSET: usize = 18;
pub(super) const HEADER_VERSION_WIDTH_OFFSET: usize = 19;
pub(super) const HEADER_VALUE_LEN_WIDTH_OFFSET: usize = 20;
pub(super) const HEADER_USER_META_MODE_OFFSET: usize = 21;
pub(super) const HEADER_VERSION_BASE_OFFSET: usize = 22;
pub(super) const HEADER_ROW_AREA_OFFSET: usize = 30;
pub(super) const HEADER_TABLE_DIRECTORY_OFFSET: usize = 34;
pub(super) const HEADER_COLUMN_DIRECTORY_OFFSET: usize = 38;
pub(super) const HEADER_COLUMN_AREA_OFFSET: usize = 42;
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

pub(super) const TABLE_ENTRY_LEN: usize = 36;
pub(super) const TABLE_ID_OFFSET: usize = 0;
pub(super) const TABLE_FIRST_ROW_OFFSET: usize = 8;
pub(super) const TABLE_ROW_COUNT_OFFSET: usize = 12;
pub(super) const TABLE_COLUMN_COUNT_OFFSET: usize = 16;
pub(super) const TABLE_RESERVED_OFFSET: usize = 18;
pub(super) const TABLE_COLUMN_DIRECTORY_START_OFFSET: usize = 20;
pub(super) const TABLE_COLUMN_DIRECTORY_END_OFFSET: usize = 24;
pub(super) const TABLE_COLUMN_AREA_START_OFFSET: usize = 28;
pub(super) const TABLE_COLUMN_AREA_END_OFFSET: usize = 32;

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
    Offset16 = 2,
    Offset32 = 3,
    Constant = 4,
    Dictionary = 5,
}

impl RowV2ColumnValueEncoding {
    fn from_wire(value: u8) -> Option<Self> {
        match value {
            0 => Some(Self::NoValues),
            1 => Some(Self::FixedWidth),
            2 => Some(Self::Offset16),
            3 => Some(Self::Offset32),
            4 => Some(Self::Constant),
            5 => Some(Self::Dictionary),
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

fn valid_width(width: usize, choices: &[usize]) -> bool {
    choices.contains(&width)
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
    let start = index.checked_mul(width).ok_or(Error::InvalidFileSize)?;
    let end = start.checked_add(width).ok_or(Error::InvalidFileSize)?;
    let value = match width {
        1 => u64::from(*bytes.get(start).ok_or(Error::InvalidFileSize)?),
        2 => u64::from(LittleEndian::read_u16(
            bytes.get(start..end).ok_or(Error::InvalidFileSize)?,
        )),
        4 => u64::from(LittleEndian::read_u32(
            bytes.get(start..end).ok_or(Error::InvalidFileSize)?,
        )),
        8 => LittleEndian::read_u64(bytes.get(start..end).ok_or(Error::InvalidFileSize)?),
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
    let expected_len = count.checked_mul(width).ok_or(Error::InvalidFileSize)?;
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
    let expected_len = count.checked_mul(width).ok_or(Error::InvalidFileSize)?;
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
        let plane_start = plane
            .checked_mul(count)
            .and_then(|start| start.checked_add(stride_start))
            .ok_or(Error::InvalidFileSize)?;
        let plane_end = plane_start
            .checked_add(index - stride_start)
            .ok_or(Error::InvalidFileSize)?;
        let plane_sum = bytes[plane_start..plane_end]
            .iter()
            .map(|byte| u64::from(*byte))
            .sum::<u64>();
        preceding_lengths = preceding_lengths
            .checked_add(plane_sum << (plane * 8))
            .ok_or(Error::InvalidFileSize)?;
    }
    end = end
        .checked_add(usize::try_from(preceding_lengths).map_err(|_| Error::InvalidFileSize)?)
        .ok_or(Error::InvalidFileSize)?;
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
        end = end.checked_add(encoded).ok_or(Error::InvalidFileSize)?;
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
    pub(super) value_len: usize,
    pub(super) version: u64,
    pub(super) meta: u8,
    pub(super) kind: RecordKind,
}

#[derive(Clone, Copy, Debug)]
struct TableEntry {
    id: i64,
    first_row: usize,
    row_count: usize,
    column_count: usize,
    directory_start: usize,
    directory_end: usize,
    area_start: usize,
    area_end: usize,
}

#[derive(Clone, Copy, Debug)]
struct ColumnDirectoryEntry {
    id: u32,
    state_encoding: RowV2ColumnStateEncoding,
    value_encoding: RowV2ColumnValueEncoding,
    value_count: usize,
    aux: u32,
    state_start: usize,
    state_end: usize,
    rank_start: usize,
    rank_end: usize,
    value_start: usize,
    value_end: usize,
    inline_value: bool,
    inline_value_start: usize,
    inline_value_end: usize,
}

#[derive(Clone, Copy, Debug, Default)]
struct ForwardColumnCursor {
    // Number of value cells before the reusable row.
    rank: usize,
    // Cumulative payload end before `rank` for Offset16/Offset32 columns.
    variable_end: usize,
}

#[derive(Default)]
pub(super) struct RowV2MaterializationBuffer {
    value: Vec<u8>,
    value_len: usize,
    cells: Vec<MaterializedCell>,
    // Parsed descriptors remain eligible only for the next row committed by a
    // successful materialization. `reusable_row` is the exact eligibility
    // boundary, including when navigation skips a row without reading it.
    cached_table: Option<TableEntry>,
    cached_columns: Vec<ColumnDirectoryEntry>,
    column_cursors: Vec<ForwardColumnCursor>,
    pending_column_cursors: Vec<ForwardColumnCursor>,
    reusable_row: Option<usize>,
}

impl RowV2MaterializationBuffer {
    pub(super) fn value(&self) -> &[u8] {
        &self.value[..self.value_len]
    }

    pub(super) fn invalidate_column_cache(&mut self) {
        self.cached_table = None;
        self.cached_columns.clear();
        self.column_cursors.clear();
        self.pending_column_cursors.clear();
        self.reusable_row = None;
    }

    fn reusable_table_for(&self, row: usize) -> Option<TableEntry> {
        if self.reusable_row != Some(row) {
            return None;
        }
        let table = self.cached_table?;
        let row_end = table.first_row.checked_add(table.row_count)?;
        (row >= table.first_row && row < row_end).then_some(table)
    }

    fn commit_column_cache(&mut self, table: TableEntry, row: usize) -> Result<()> {
        let reusable_row = row.checked_add(1).ok_or(Error::InvalidFileSize)?;
        if self.pending_column_cursors.len() != self.cached_columns.len() {
            return Err(Error::InvalidFileSize);
        }
        std::mem::swap(&mut self.column_cursors, &mut self.pending_column_cursors);
        self.pending_column_cursors.clear();
        self.cached_table = Some(table);
        self.reusable_row = Some(reusable_row);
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
                    .ok_or(Error::InvalidFileSize)?;
            }
            RowV2CellState::Value => {
                self.non_null_count = self
                    .non_null_count
                    .checked_add(1)
                    .ok_or(Error::InvalidFileSize)?;
                self.value_bytes = self
                    .value_bytes
                    .checked_add(cell.value.len()?)
                    .ok_or(Error::InvalidFileSize)?;
            }
        }
        self.max_column_id = cell.id;
        Ok(())
    }

    fn finish(self, expected_len: usize) -> Result<RowV2Layout> {
        if self.non_null_count > u16::MAX as usize || self.null_count > u16::MAX as usize {
            return Err(invalid("materialized RowV2 column count exceeds u16"));
        }
        let is_big = self.max_column_id > u8::MAX as u32 || self.value_bytes > u16::MAX as usize;
        let id_width = if is_big { 4 } else { 1 };
        let offset_width = if is_big { 4 } else { 2 };
        let id_count = self
            .non_null_count
            .checked_add(self.null_count)
            .ok_or(Error::InvalidFileSize)?;
        let id_bytes = id_count
            .checked_mul(id_width)
            .ok_or(Error::InvalidFileSize)?;
        let offset_bytes = self
            .non_null_count
            .checked_mul(offset_width)
            .ok_or(Error::InvalidFileSize)?;
        let encoded_len = ROW_V2_HEADER_LEN
            .checked_add(id_bytes)
            .and_then(|len| len.checked_add(offset_bytes))
            .and_then(|len| len.checked_add(self.value_bytes))
            .ok_or(Error::InvalidFileSize)?;
        if encoded_len != expected_len {
            return Err(invalid(
                "materialized RowV2 length differs from row metadata",
            ));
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
        let null_id_cursor = value_id_cursor
            .checked_add(
                layout
                    .non_null_count
                    .checked_mul(id_width)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)?;
        let offset_cursor = null_id_cursor
            .checked_add(
                layout
                    .null_count
                    .checked_mul(id_width)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)?;
        let value_cursor = offset_cursor
            .checked_add(
                layout
                    .non_null_count
                    .checked_mul(offset_width)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)?;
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
            self.null_id_cursor = self
                .null_id_cursor
                .checked_add(self.id_width)
                .ok_or(Error::InvalidFileSize)?;
            return Ok(());
        }
        let value_len = cell.value.len()?;
        write_width(self.output, self.value_id_cursor, cell.id, self.id_width)?;
        self.value_id_cursor = self
            .value_id_cursor
            .checked_add(self.id_width)
            .ok_or(Error::InvalidFileSize)?;
        self.value_cursor = self
            .value_cursor
            .checked_add(value_len)
            .ok_or(Error::InvalidFileSize)?;
        write_width(
            self.output,
            self.offset_cursor,
            u32::try_from(self.value_cursor - self.values_start)
                .map_err(|_| Error::InvalidFileSize)?,
            self.offset_width,
        )?;
        self.offset_cursor = self
            .offset_cursor
            .checked_add(self.offset_width)
            .ok_or(Error::InvalidFileSize)?;
        let value_start = self
            .value_cursor
            .checked_sub(value_len)
            .ok_or(Error::InvalidFileSize)?;
        let target = self
            .output
            .get_mut(value_start..self.value_cursor)
            .ok_or(Error::InvalidFileSize)?;
        match cell.value {
            MaterializedValue::None => Err(invalid("value cell has no materialized value")),
            MaterializedValue::Contiguous { start, end } => {
                target.copy_from_slice(body.get(start..end).ok_or(Error::InvalidFileSize)?);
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
                let len = count.checked_mul(width).ok_or(Error::InvalidFileSize)?;
                let bytes = body
                    .get(start..start.checked_add(len).ok_or(Error::InvalidFileSize)?)
                    .ok_or(Error::InvalidFileSize)?;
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
            Self::Contiguous { start, end } => end.checked_sub(start).ok_or(Error::InvalidFileSize),
            Self::BytePlane { width, .. } => Ok(width),
        }
    }
}

/// A structurally checked, lazily decoded SplitColumnsBlock body.
///
/// This view is immutable and contains no iterator cursor or materialization
/// state, so the block cache and multiple iterators can share it through
/// `Arc`. Mutable navigation remains owned by `SplitColumnsBlockIterator`.
#[derive(Clone)]
pub(super) struct SplitColumnsBlockView {
    body: Bytes,
    row_count: usize,
    table_count: usize,
    flags: u16,
    key_end_width: usize,
    version_width: usize,
    value_len_width: usize,
    user_meta_mode: u8,
    version_base: u64,
    common_prefix: Section,
    key_ends: Section,
    version_deltas: Section,
    value_lens: Section,
    row_tags: Section,
    rank_checkpoints: Section,
    table_directory: Section,
    column_directory: Section,
    column_area: Section,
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
            .field("table_count", &self.table_count)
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
        let table_count = checked_u32(data, HEADER_TABLE_COUNT_OFFSET)?;
        if row_count == 0 || row_count > i32::MAX as usize {
            return Err(invalid("row count is out of range"));
        }
        if table_count == 0 || table_count > row_count {
            return Err(invalid("table count is out of range"));
        }
        let common_prefix_len = checked_u32(data, HEADER_COMMON_PREFIX_LEN_OFFSET)?;
        let key_end_width = usize::from(data[HEADER_KEY_END_WIDTH_OFFSET]);
        let version_width = usize::from(data[HEADER_VERSION_WIDTH_OFFSET]);
        let value_len_width = usize::from(data[HEADER_VALUE_LEN_WIDTH_OFFSET]);
        let user_meta_mode = data[HEADER_USER_META_MODE_OFFSET];
        if !valid_width(key_end_width, &[2, 4])
            || !valid_width(version_width, &[1, 2, 4, 8])
            || !valid_width(value_len_width, &[1, 2, 4])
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
            checked_u32(data, HEADER_TABLE_DIRECTORY_OFFSET)?,
            checked_u32(data, HEADER_COLUMN_DIRECTORY_OFFSET)?,
            checked_u32(data, HEADER_COLUMN_AREA_OFFSET)?,
            checked_u32(data, HEADER_KEY_SUFFIXES_OFFSET)?,
            checked_u32(data, HEADER_OLD_VERSIONS_OFFSET)?,
            checked_u32(data, HEADER_USER_METAS_OFFSET)?,
            checked_u32(data, HEADER_RAW_VALUES_OFFSET)?,
            checked_u32(data, HEADER_BLOB_REFS_OFFSET)?,
            checked_u32(data, HEADER_BODY_LEN_OFFSET)?,
        ];
        if offsets[9] != data.len()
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
        let value_lens_len = row_count
            .checked_mul(value_len_width)
            .ok_or(Error::InvalidFileSize)?;
        let tags_len = row_count;
        let ranks_len = rank_count
            .checked_mul(ROW_RANK_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let row_area_len = key_ends_len
            .checked_add(versions_len)
            .and_then(|len| len.checked_add(value_lens_len))
            .and_then(|len| len.checked_add(tags_len))
            .and_then(|len| len.checked_add(ranks_len))
            .ok_or(Error::InvalidFileSize)?;
        if offsets[1]
            != offsets[0]
                .checked_add(row_area_len)
                .ok_or(Error::InvalidFileSize)?
        {
            return Err(invalid("row area has an invalid length"));
        }
        let expected_table_end = offsets[1]
            .checked_add(
                table_count
                    .checked_mul(TABLE_ENTRY_LEN)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)?;
        if offsets[2] != expected_table_end {
            return Err(invalid("table directory has an invalid length"));
        }
        let user_meta_present = flags & HAS_USER_METAS_FLAG != 0;
        let user_meta_has_arena = offsets[6] != offsets[7];
        if user_meta_present != (user_meta_mode != USER_META_NONE)
            || user_meta_has_arena != (user_meta_mode != USER_META_NONE)
        {
            return Err(invalid("user metadata flag and mode disagree"));
        }
        if (flags & HAS_OLD_VERSIONS_FLAG == 0) != (offsets[5] == offsets[6]) {
            return Err(invalid("old-version flag and arena disagree"));
        }
        if (flags & HAS_BLOB_REFS_FLAG == 0) != (offsets[8] == offsets[9]) {
            return Err(invalid("BlobRef flag and arena disagree"));
        }
        let column_has_arena = offsets[2] != offsets[3] || offsets[3] != offsets[4];
        if column_has_arena != (flags & HAS_COLUMNS_FLAG != 0) {
            return Err(invalid("column flag and directory/area disagree"));
        }
        if offsets[9]
            .checked_sub(offsets[8])
            .ok_or(Error::InvalidFileSize)?
            % BLOB_REF_WIRE_LEN
            != 0
        {
            return Err(invalid("BlobRef arena has an invalid length"));
        }
        if offsets[6]
            .checked_sub(offsets[5])
            .ok_or(Error::InvalidFileSize)?
            % VALUE_VERSION_LEN
            != 0
        {
            return Err(invalid("old-version arena has an invalid length"));
        }
        if user_meta_mode == USER_META_FIXED {
            let user_len = offsets[7]
                .checked_sub(offsets[6])
                .ok_or(Error::InvalidFileSize)?;
            if user_len == 0 || user_len % row_count != 0 || user_len / row_count > u8::MAX as usize
            {
                return Err(invalid("fixed user metadata arena is invalid"));
            }
        } else if matches!(user_meta_mode, USER_META_OFFSETS16 | USER_META_OFFSETS32) {
            let user_len = offsets[7]
                .checked_sub(offsets[6])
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
            let offset_end = offsets[6]
                .checked_add(offsets_len)
                .ok_or(Error::InvalidFileSize)?;
            let offset_bytes = data
                .get(offsets[6]..offset_end)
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
        let value_lens = Section::new(
            version_deltas.end,
            version_deltas
                .end
                .checked_add(value_lens_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let row_tags = Section::new(
            value_lens.end,
            value_lens
                .end
                .checked_add(tags_len)
                .ok_or(Error::InvalidFileSize)?,
        );
        let rank_checkpoints = Section::new(row_tags.end, offsets[1]);
        let view = Self {
            body,
            row_count,
            table_count,
            flags,
            key_end_width,
            version_width,
            value_len_width,
            user_meta_mode,
            version_base,
            common_prefix: Section::new(HEADER_LEN, expected_row_area),
            key_ends,
            version_deltas,
            value_lens,
            row_tags,
            rank_checkpoints,
            table_directory: Section::new(offsets[1], offsets[2]),
            column_directory: Section::new(offsets[2], offsets[3]),
            column_area: Section::new(offsets[3], offsets[4]),
            key_suffixes: Section::new(offsets[4], offsets[5]),
            old_versions: Section::new(offsets[5], offsets[6]),
            user_metas: Section::new(offsets[6], offsets[7]),
            raw_values: Section::new(offsets[7], offsets[8]),
            blob_refs: Section::new(offsets[8], offsets[9]),
        };
        view.validate_rank_checkpoint_extents()?;
        view.validate_table_extents()?;
        Ok(view)
    }

    fn body(&self) -> &[u8] {
        self.body.chunk()
    }

    /// Returns the encoded body size retained by this parsed view.
    pub(super) fn body_len(&self) -> usize {
        self.body.len()
    }

    /// Clones the encoded body handle without copying its bytes.
    pub(super) fn body_bytes(&self) -> Bytes {
        self.body.clone()
    }

    pub(super) fn row_count(&self) -> usize {
        self.row_count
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

    fn value_len_at(&self, row: usize) -> Result<usize> {
        usize::try_from(read_byte_plane_packed_at(
            self.value_lens.get(self.body()),
            row,
            self.row_count,
            self.value_len_width,
        )?)
        .map_err(|_| Error::InvalidFileSize)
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
            ranks.0 = ranks
                .0
                .checked_add(self.value_len_at(row)?)
                .ok_or(Error::InvalidFileSize)?;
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
        let value_len = self.value_len_at(row)?;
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
                if value_len != 0 {
                    return Err(invalid("tombstone has a non-zero value length"));
                }
            }
            RecordKind::BlobRef => {
                meta |= BIT_BLOB_REF;
                if value_len != BLOB_REF_WIRE_LEN || self.flags & HAS_BLOB_REFS_FLAG == 0 {
                    return Err(invalid("BlobRef row has an invalid value length"));
                }
            }
            RecordKind::RawValue => {}
            RecordKind::RowV2Columns => {
                if value_len == 0 || value_len > MAX_COLUMNIZED_INPUT_BYTES {
                    return Err(invalid("RowV2 row has an invalid value length"));
                }
            }
        }
        Ok(RowEntry {
            row,
            key_start,
            key_end,
            value_len,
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
        let start = self.ranks_before(entry.row)?.0;
        let end = start
            .checked_add(entry.value_len)
            .ok_or(Error::InvalidFileSize)?;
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

    fn table_entry(&self, index: usize) -> Result<TableEntry> {
        if index >= self.table_count {
            return Err(Error::InvalidFileSize);
        }
        let start = index
            .checked_mul(TABLE_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let end = start
            .checked_add(TABLE_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        let bytes = self
            .table_directory
            .get(self.body())
            .get(start..end)
            .ok_or(Error::InvalidFileSize)?;
        if LittleEndian::read_u16(&bytes[TABLE_RESERVED_OFFSET..]) != 0 {
            return Err(invalid("reserved table bytes are not zero"));
        }
        let entry = TableEntry {
            id: LittleEndian::read_i64(&bytes[TABLE_ID_OFFSET..]),
            first_row: LittleEndian::read_u32(&bytes[TABLE_FIRST_ROW_OFFSET..]) as usize,
            row_count: LittleEndian::read_u32(&bytes[TABLE_ROW_COUNT_OFFSET..]) as usize,
            column_count: LittleEndian::read_u16(&bytes[TABLE_COLUMN_COUNT_OFFSET..]) as usize,
            directory_start: LittleEndian::read_u32(&bytes[TABLE_COLUMN_DIRECTORY_START_OFFSET..])
                as usize,
            directory_end: LittleEndian::read_u32(&bytes[TABLE_COLUMN_DIRECTORY_END_OFFSET..])
                as usize,
            area_start: LittleEndian::read_u32(&bytes[TABLE_COLUMN_AREA_START_OFFSET..]) as usize,
            area_end: LittleEndian::read_u32(&bytes[TABLE_COLUMN_AREA_END_OFFSET..]) as usize,
        };
        let row_end = entry
            .first_row
            .checked_add(entry.row_count)
            .ok_or(Error::InvalidFileSize)?;
        if entry.row_count == 0
            || row_end > self.row_count
            || entry.directory_start > entry.directory_end
            || entry.directory_end > self.column_directory.len()
            || entry.area_start > entry.area_end
            || entry.area_end > self.column_area.len()
        {
            return Err(invalid("table directory range is invalid"));
        }
        Ok(entry)
    }

    fn validate_table_extents(&self) -> Result<()> {
        let mut next_row = 0usize;
        let mut next_directory = 0usize;
        let mut next_area = 0usize;
        let mut previous_id = None;
        for index in 0..self.table_count {
            let entry = self.table_entry(index)?;
            if entry.first_row != next_row
                || entry.directory_start != next_directory
                || entry.area_start != next_area
            {
                return Err(invalid("table directories are not contiguous"));
            }
            next_row = entry
                .first_row
                .checked_add(entry.row_count)
                .ok_or(Error::InvalidFileSize)?;
            next_directory = entry.directory_end;
            next_area = entry.area_end;
            if previous_id == Some(entry.id) {
                return Err(invalid("adjacent table runs have the same identity"));
            }
            previous_id = Some(entry.id);
        }
        if next_row != self.row_count
            || next_directory != self.column_directory.len()
            || next_area != self.column_area.len()
        {
            return Err(invalid("table directory does not consume rows or columns"));
        }
        Ok(())
    }

    fn table_for_row(&self, row: usize) -> Result<TableEntry> {
        if row >= self.row_count {
            return Err(Error::InvalidFileSize);
        }
        let mut left = 0usize;
        let mut right = self.table_count;
        while left < right {
            let middle = left + (right - left) / 2;
            let table = self.table_entry(middle)?;
            if row < table.first_row {
                right = middle;
            } else if row
                >= table
                    .first_row
                    .checked_add(table.row_count)
                    .ok_or(Error::InvalidFileSize)?
            {
                left = middle + 1;
            } else {
                return Ok(table);
            }
        }
        Err(invalid("row has no table directory entry"))
    }

    fn column_directory_entry(
        &self,
        table: TableEntry,
        cursor: &mut usize,
        previous_id: u32,
        area_cursor: &mut usize,
    ) -> Result<ColumnDirectoryEntry> {
        let directory = self.column_directory.get(self.body());
        let entries_end = table.directory_end;
        if *cursor < table.directory_start || *cursor >= entries_end {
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
        *cursor = cursor.checked_add(1).ok_or(Error::InvalidFileSize)?;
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
        let (state_start, state_len, rank_start, rank_len) = match state_encoding {
            RowV2ColumnStateEncoding::AllValue | RowV2ColumnStateEncoding::AllNull => (0, 0, 0, 0),
            RowV2ColumnStateEncoding::Bitmaps => {
                let state_start = *area_cursor;
                let state_len = decode_var_u32(directory, cursor)? as usize;
                *area_cursor = area_cursor
                    .checked_add(state_len)
                    .ok_or(Error::InvalidFileSize)?;
                let rank_start = *area_cursor;
                let rank_len = decode_var_u32(directory, cursor)? as usize;
                *area_cursor = area_cursor
                    .checked_add(rank_len)
                    .ok_or(Error::InvalidFileSize)?;
                (state_start, state_len, rank_start, rank_len)
            }
        };
        let inline = tag & COLUMN_INLINE_VALUE != 0;
        if inline && value_count == 0 {
            return Err(invalid("empty column cannot carry inline data"));
        }
        let (value_start, value_len, inline_value, inline_value_start, inline_value_end) =
            if value_count == 0 {
                (0, 0, false, 0, 0)
            } else if inline {
                let len = decode_var_u32(directory, cursor)? as usize;
                let start = *cursor;
                let end = start.checked_add(len).ok_or(Error::InvalidFileSize)?;
                if end > entries_end {
                    return Err(invalid("inline column value is truncated"));
                }
                *cursor = end;
                (0, 0, true, start, end)
            } else {
                let start = *area_cursor;
                let len = decode_var_u32(directory, cursor)? as usize;
                *area_cursor = area_cursor.checked_add(len).ok_or(Error::InvalidFileSize)?;
                (start, len, false, 0, 0)
            };
        if *cursor > entries_end || *cursor <= entry_start {
            return Err(invalid("column directory entry is invalid"));
        }
        let state_end = state_start
            .checked_add(state_len)
            .ok_or(Error::InvalidFileSize)?;
        let rank_end = rank_start
            .checked_add(rank_len)
            .ok_or(Error::InvalidFileSize)?;
        let value_end = value_start
            .checked_add(value_len)
            .ok_or(Error::InvalidFileSize)?;
        if *area_cursor > table.area_end
            || state_end > table.area_end
            || rank_end > table.area_end
            || value_end > table.area_end
        {
            return Err(invalid("column area reference is out of range"));
        }
        if state_encoding == RowV2ColumnStateEncoding::AllValue && value_count != table.row_count {
            return Err(invalid("all-value column has an invalid value count"));
        }
        if state_encoding == RowV2ColumnStateEncoding::AllNull && value_count != 0 {
            return Err(invalid("all-null column has values"));
        }
        if (value_count == 0) != (value_encoding == RowV2ColumnValueEncoding::NoValues) {
            return Err(invalid("column value count and encoding disagree"));
        }
        if value_count > table.row_count {
            return Err(invalid("column value count exceeds table rows"));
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
        Ok(ColumnDirectoryEntry {
            id,
            state_encoding,
            value_encoding,
            value_count,
            aux,
            state_start,
            state_end,
            rank_start,
            rank_end,
            value_start,
            value_end,
            inline_value,
            inline_value_start,
            inline_value_end,
        })
    }

    fn decode_column_directory(
        &self,
        table: TableEntry,
        columns: &mut Vec<ColumnDirectoryEntry>,
    ) -> Result<()> {
        columns.clear();
        columns.reserve(table.column_count);
        let mut cursor = table.directory_start;
        let mut area_cursor = table.area_start;
        let mut previous_id = 0u32;
        for _ in 0..table.column_count {
            let column =
                self.column_directory_entry(table, &mut cursor, previous_id, &mut area_cursor)?;
            self.validate_column_state_extents(table, column)?;
            previous_id = column.id;
            columns.push(column);
        }
        if cursor != table.directory_end || area_cursor != table.area_end {
            return Err(invalid("column entries do not consume their table ranges"));
        }
        Ok(())
    }

    fn validate_column_state_extents(
        &self,
        table: TableEntry,
        column: ColumnDirectoryEntry,
    ) -> Result<()> {
        if column.state_encoding != RowV2ColumnStateEncoding::Bitmaps {
            return Ok(());
        }
        let bitmap_bytes = table.row_count.div_ceil(8);
        let bitmap_len = bitmap_bytes.checked_mul(2).ok_or(Error::InvalidFileSize)?;
        if column.state_end - column.state_start != bitmap_len {
            return Err(invalid("column bitmap length is invalid"));
        }
        let rank_len = table
            .row_count
            .div_ceil(RANK_CHECKPOINT_STRIDE)
            .checked_mul(COLUMN_RANK_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        if column.rank_end - column.rank_start != rank_len {
            return Err(invalid("column rank length is invalid"));
        }
        Ok(())
    }

    fn column_rank_checkpoint(
        &self,
        column: ColumnDirectoryEntry,
        checkpoint: usize,
    ) -> Result<usize> {
        let start = column
            .rank_start
            .checked_add(
                checkpoint
                    .checked_mul(COLUMN_RANK_ENTRY_LEN)
                    .ok_or(Error::InvalidFileSize)?,
            )
            .ok_or(Error::InvalidFileSize)?;
        let end = start
            .checked_add(COLUMN_RANK_ENTRY_LEN)
            .ok_or(Error::InvalidFileSize)?;
        if end > column.rank_end {
            return Err(Error::InvalidFileSize);
        }
        let entry = self
            .column_area
            .get(self.body())
            .get(start..end)
            .ok_or(Error::InvalidFileSize)?;
        Ok(LittleEndian::read_u32(entry) as usize)
    }

    fn state_and_rank(
        &self,
        table: TableEntry,
        column: ColumnDirectoryEntry,
        local_row: usize,
    ) -> Result<(RowV2CellState, usize)> {
        if local_row >= table.row_count {
            return Err(invalid("column row is out of range"));
        }
        match column.state_encoding {
            RowV2ColumnStateEncoding::AllValue => Ok((RowV2CellState::Value, local_row)),
            RowV2ColumnStateEncoding::AllNull => Ok((RowV2CellState::Null, 0)),
            RowV2ColumnStateEncoding::Bitmaps => {
                let bitmap_bytes = table.row_count.div_ceil(8);
                let area = self.column_area.get(self.body());
                let value_bits_end = column
                    .state_start
                    .checked_add(bitmap_bytes)
                    .ok_or(Error::InvalidFileSize)?;
                let value_bits = area
                    .get(column.state_start..value_bits_end)
                    .ok_or(Error::InvalidFileSize)?;
                let null_bits = area
                    .get(value_bits_end..column.state_end)
                    .ok_or(Error::InvalidFileSize)?;
                let bit = 1u8 << (local_row % 8);
                let value = value_bits[local_row / 8] & bit != 0;
                let null = null_bits[local_row / 8] & bit != 0;
                if value && null {
                    return Err(invalid("column value and null bitmaps overlap"));
                }
                let checkpoint = local_row / RANK_CHECKPOINT_STRIDE;
                let chunk_start = checkpoint
                    .checked_mul(RANK_CHECKPOINT_STRIDE)
                    .ok_or(Error::InvalidFileSize)?;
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
                    preceding = preceding
                        .checked_add((value_bits[end_byte] & mask).count_ones() as usize)
                        .ok_or(Error::InvalidFileSize)?;
                }
                let rank = base.checked_add(preceding).ok_or(Error::InvalidFileSize)?;
                let state = if value {
                    RowV2CellState::Value
                } else if null {
                    RowV2CellState::Null
                } else {
                    RowV2CellState::Absent
                };
                if (state == RowV2CellState::Value && rank >= column.value_count)
                    || rank > column.value_count
                {
                    return Err(invalid("column rank exceeds value count"));
                }
                Ok((state, rank))
            }
        }
    }

    fn forward_state_and_rank(
        &self,
        table: TableEntry,
        column: ColumnDirectoryEntry,
        local_row: usize,
        cursor: ForwardColumnCursor,
    ) -> Result<(RowV2CellState, usize)> {
        if local_row >= table.row_count {
            return Err(invalid("column row is out of range"));
        }
        let state = match column.state_encoding {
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
                let bitmap_bytes = table.row_count.div_ceil(8);
                let area = self.column_area.get(self.body());
                let value_bits_end = column
                    .state_start
                    .checked_add(bitmap_bytes)
                    .ok_or(Error::InvalidFileSize)?;
                let value_bits = area
                    .get(column.state_start..value_bits_end)
                    .ok_or(Error::InvalidFileSize)?;
                let null_bits = area
                    .get(value_bits_end..column.state_end)
                    .ok_or(Error::InvalidFileSize)?;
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
        if (state == RowV2CellState::Value && cursor.rank >= column.value_count)
            || cursor.rank > column.value_count
        {
            return Err(invalid("column rank exceeds value count"));
        }
        Ok((state, cursor.rank))
    }

    fn column_value_bytes(&self, column: ColumnDirectoryEntry) -> Result<(&[u8], usize)> {
        let (bytes, body_start) = if column.inline_value {
            (
                self.column_directory
                    .get(self.body())
                    .get(column.inline_value_start..column.inline_value_end)
                    .ok_or(Error::InvalidFileSize)?,
                self.column_directory
                    .start
                    .checked_add(column.inline_value_start)
                    .ok_or(Error::InvalidFileSize)?,
            )
        } else {
            (
                self.column_area
                    .get(self.body())
                    .get(column.value_start..column.value_end)
                    .ok_or(Error::InvalidFileSize)?,
                self.column_area
                    .start
                    .checked_add(column.value_start)
                    .ok_or(Error::InvalidFileSize)?,
            )
        };
        Ok((bytes, body_start))
    }

    fn variable_end_before(&self, column: ColumnDirectoryEntry, rank: usize) -> Result<usize> {
        let width = match column.value_encoding {
            RowV2ColumnValueEncoding::Offset16 => 2,
            RowV2ColumnValueEncoding::Offset32 => 4,
            _ => return Ok(0),
        };
        if rank == 0 {
            return Ok(0);
        }
        let (bytes, _) = self.column_value_bytes(column)?;
        let offsets_len = column
            .value_count
            .checked_mul(width)
            .ok_or(Error::InvalidFileSize)?;
        let offsets = bytes
            .get(..offsets_len)
            .ok_or_else(|| invalid("column offsets are truncated"))?;
        Ok(read_end_range(
            offsets,
            rank - 1,
            column.value_count,
            width,
            VALUE_END_CHECKPOINT_STRIDE,
        )?
        .1)
    }

    fn column_value(
        &self,
        column: ColumnDirectoryEntry,
        rank: usize,
        variable_start: usize,
    ) -> Result<(MaterializedValue, usize)> {
        let (bytes, body_start) = self.column_value_bytes(column)?;
        let (local, variable_end) = match column.value_encoding {
            RowV2ColumnValueEncoding::NoValues => {
                return Err(invalid("NoValues column has a value state"));
            }
            RowV2ColumnValueEncoding::FixedWidth => {
                let width = column.aux as usize;
                let expected_len = width
                    .checked_mul(column.value_count)
                    .ok_or(Error::InvalidFileSize)?;
                if bytes.len() != expected_len || rank >= column.value_count {
                    return Err(invalid("fixed-width column payload is invalid"));
                }
                if width > 1 {
                    return Ok((
                        MaterializedValue::BytePlane {
                            start: body_start,
                            rank,
                            count: column.value_count,
                            width,
                        },
                        variable_start,
                    ));
                }
                let start = rank.checked_mul(width).ok_or(Error::InvalidFileSize)?;
                (
                    (
                        start,
                        start.checked_add(width).ok_or(Error::InvalidFileSize)?,
                    ),
                    variable_start,
                )
            }
            RowV2ColumnValueEncoding::Constant => {
                if rank >= column.value_count {
                    return Err(invalid("constant column payload is invalid"));
                }
                ((0, bytes.len()), variable_start)
            }
            RowV2ColumnValueEncoding::Offset16 | RowV2ColumnValueEncoding::Offset32 => {
                let width = if column.value_encoding == RowV2ColumnValueEncoding::Offset16 {
                    2
                } else {
                    4
                };
                let offsets_len = column
                    .value_count
                    .checked_mul(width)
                    .ok_or(Error::InvalidFileSize)?;
                let offsets = bytes
                    .get(..offsets_len)
                    .ok_or_else(|| invalid("column offsets are truncated"))?;
                let values = &bytes[offsets_len..];
                let encoded = usize::try_from(read_byte_plane_packed_at(
                    offsets,
                    rank,
                    column.value_count,
                    width,
                )?)
                .map_err(|_| Error::InvalidFileSize)?;
                let end = if (rank + 1).is_multiple_of(VALUE_END_CHECKPOINT_STRIDE) {
                    encoded
                } else {
                    variable_start
                        .checked_add(encoded)
                        .ok_or(Error::InvalidFileSize)?
                };
                if variable_start > end || end > values.len() {
                    return Err(invalid("column offset range is invalid"));
                }
                (
                    (
                        offsets_len
                            .checked_add(variable_start)
                            .ok_or(Error::InvalidFileSize)?,
                        offsets_len.checked_add(end).ok_or(Error::InvalidFileSize)?,
                    ),
                    end,
                )
            }
            RowV2ColumnValueEncoding::Dictionary => (
                decode_dictionary_value_range(bytes, column.value_count, rank)?,
                variable_start,
            ),
        };
        Ok((
            MaterializedValue::Contiguous {
                start: body_start
                    .checked_add(local.0)
                    .ok_or(Error::InvalidFileSize)?,
                end: body_start
                    .checked_add(local.1)
                    .ok_or(Error::InvalidFileSize)?,
            },
            variable_end,
        ))
    }

    pub(super) fn materialize_row_for_entry(
        &self,
        entry: RowEntry,
        expected_len: usize,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<()> {
        buffer.value_len = 0;
        let result = (|| {
            let (layout, table) = self.collect_row_v2_for_entry(entry, expected_len, buffer)?;
            if buffer.value.len() < layout.encoded_len {
                buffer.value.resize(layout.encoded_len, 0);
            }
            Self::encode_collected_row(
                &layout,
                &mut buffer.value[..layout.encoded_len],
                &buffer.cells,
                self.body(),
            )?;
            buffer.commit_column_cache(table, entry.row)?;
            buffer.value_len = layout.encoded_len;
            Ok(())
        })();
        if result.is_err() {
            buffer.invalidate_column_cache();
        }
        result
    }

    pub(super) fn encode_row_for_point_get(
        &self,
        entry: RowEntry,
        expected_len: usize,
        output: &mut [u8],
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<()> {
        buffer.invalidate_column_cache();
        buffer.cells.clear();
        let result = (|| {
            if entry.kind != RecordKind::RowV2Columns {
                return Err(invalid("column access requires a columnized RowV2 row"));
            }
            let table = self.table_for_row(entry.row)?;
            let local_row = entry.row - table.first_row;
            // Every selected cell consumes at least one column-ID byte in the
            // encoded row. A table run can contain a much larger sparse union
            // of columns, so reserving its full column count would turn a
            // small point get into a multi-megabyte temporary allocation.
            buffer.cells.reserve(
                table
                    .column_count
                    .min(expected_len.saturating_sub(ROW_V2_HEADER_LEN)),
            );
            let mut directory_cursor = table.directory_start;
            let mut area_cursor = table.area_start;
            let mut previous_id = 0u32;
            let mut layout = RowV2LayoutBuilder::default();
            for _ in 0..table.column_count {
                let column = self.column_directory_entry(
                    table,
                    &mut directory_cursor,
                    previous_id,
                    &mut area_cursor,
                )?;
                self.validate_column_state_extents(table, column)?;
                previous_id = column.id;
                let (state, rank) = self.state_and_rank(table, column, local_row)?;
                if state == RowV2CellState::Absent {
                    continue;
                }
                let value = if state == RowV2CellState::Value {
                    self.column_value(column, rank, self.variable_end_before(column, rank)?)?
                        .0
                } else {
                    MaterializedValue::None
                };
                let cell = MaterializedCell {
                    id: column.id,
                    state,
                    value,
                };
                layout.add(cell)?;
                buffer.cells.push(cell);
            }
            if directory_cursor != table.directory_end || area_cursor != table.area_end {
                return Err(invalid("column entries do not consume their table ranges"));
            }
            let layout = layout.finish(expected_len)?;
            Self::encode_collected_row(&layout, output, &buffer.cells, self.body())
        })();
        if result.is_err() {
            buffer.cells.clear();
        }
        result
    }

    fn collect_row_v2_for_entry(
        &self,
        entry: RowEntry,
        expected_len: usize,
        buffer: &mut RowV2MaterializationBuffer,
    ) -> Result<(RowV2Layout, TableEntry)> {
        if entry.kind != RecordKind::RowV2Columns {
            return Err(invalid("column access requires a columnized RowV2 row"));
        }
        let (table, use_forward_cursors) = if let Some(table) = buffer.reusable_table_for(entry.row)
        {
            if buffer.column_cursors.len() != buffer.cached_columns.len() {
                return Err(Error::InvalidFileSize);
            }
            (table, true)
        } else {
            buffer.invalidate_column_cache();
            let table = self.table_for_row(entry.row)?;
            self.decode_column_directory(table, &mut buffer.cached_columns)?;
            (table, false)
        };
        let local_row = entry.row - table.first_row;
        buffer.cells.clear();
        buffer.pending_column_cursors.clear();
        buffer
            .pending_column_cursors
            .reserve(buffer.cached_columns.len());
        let mut layout = RowV2LayoutBuilder::default();
        for (index, &column) in buffer.cached_columns.iter().enumerate() {
            let (state, rank, mut next_cursor) = if use_forward_cursors {
                let cursor = *buffer
                    .column_cursors
                    .get(index)
                    .ok_or(Error::InvalidFileSize)?;
                let (state, rank) =
                    self.forward_state_and_rank(table, column, local_row, cursor)?;
                (state, rank, cursor)
            } else {
                let (state, rank) = self.state_and_rank(table, column, local_row)?;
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
                next_cursor.rank = next_cursor
                    .rank
                    .checked_add(1)
                    .ok_or(Error::InvalidFileSize)?;
                next_cursor.variable_end = variable_end;
                value
            } else {
                MaterializedValue::None
            };
            buffer.pending_column_cursors.push(next_cursor);
            let cell = MaterializedCell {
                id: column.id,
                state,
                value,
            };
            layout.add(cell)?;
            buffer.cells.push(cell);
        }
        Ok((layout.finish(expected_len)?, table))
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

fn decode_var_u32(bytes: &[u8], cursor: &mut usize) -> Result<u32> {
    let mut value = 0u32;
    for shift in (0..35).step_by(7) {
        let byte = *bytes
            .get(*cursor)
            .ok_or_else(|| invalid("varint is truncated"))?;
        *cursor = cursor.checked_add(1).ok_or(Error::InvalidFileSize)?;
        if shift == 28 && byte & 0xf0 != 0 {
            return Err(invalid("varint overflows u32"));
        }
        value |= u32::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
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
    let end = offset.checked_add(width).ok_or(Error::InvalidFileSize)?;
    let target = output.get_mut(offset..end).ok_or(Error::InvalidFileSize)?;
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
    if bytes.len() < 4 || rank >= value_count {
        return Err(invalid("dictionary header or rank is invalid"));
    }
    let dictionary_count = LittleEndian::read_u16(bytes) as usize;
    let offset_width = bytes[2] as usize;
    let index_width = bytes[3] as usize;
    if dictionary_count == 0 || !matches!(offset_width, 2 | 4) || !matches!(index_width, 1 | 2) {
        return Err(invalid("dictionary header is invalid"));
    }
    let offsets_start = 4usize;
    let values_start = offsets_start
        .checked_add(
            dictionary_count
                .checked_mul(offset_width)
                .ok_or(Error::InvalidFileSize)?,
        )
        .ok_or(Error::InvalidFileSize)?;
    let values_end = values_start
        .checked_add(
            read_packed_at(&bytes[offsets_start..], dictionary_count - 1, offset_width)? as usize,
        )
        .ok_or(Error::InvalidFileSize)?;
    let indexes_len = value_count
        .checked_mul(index_width)
        .ok_or(Error::InvalidFileSize)?;
    if values_end
        .checked_add(indexes_len)
        .ok_or(Error::InvalidFileSize)?
        != bytes.len()
    {
        return Err(invalid("dictionary payload length is invalid"));
    }
    let dictionary_index = read_packed_at(&bytes[values_end..], rank, index_width)? as usize;
    if dictionary_index >= dictionary_count {
        return Err(invalid("dictionary index is out of range"));
    }
    let start = if dictionary_index == 0 {
        0
    } else {
        read_packed_at(&bytes[offsets_start..], dictionary_index - 1, offset_width)? as usize
    };
    let end = read_packed_at(&bytes[offsets_start..], dictionary_index, offset_width)? as usize;
    let value_end = values_start
        .checked_add(end)
        .ok_or(Error::InvalidFileSize)?;
    if start > end || value_end > values_end {
        return Err(invalid("dictionary value range is invalid"));
    }
    Ok((
        values_start
            .checked_add(start)
            .ok_or(Error::InvalidFileSize)?,
        value_end,
    ))
}
