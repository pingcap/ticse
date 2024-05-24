// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;

use bytes::Bytes;
use collections::HashMap;
use tidb_query_datatype::{FieldTypeFlag, FieldTypeTp};
use tipb::ColumnInfo;

use crate::table::{
    sstable::{File, LZ4_COMPRESSION},
    ChecksumType,
};

pub(crate) const HANDLE_COL_ID: i32 = -1;
pub(crate) const VERSION_COL_ID: i32 = -1024;

#[derive(Default, Clone, Debug)]
pub struct Schema {
    pub table_id: i64,
    pub handle_column: ColumnInfo,
    pub version_column: ColumnInfo,
    pub columns: Vec<ColumnInfo>,
}

pub struct ColumnarFileFooter {
    pub index_offset: u32,
    pub properties_offset: u32,
    pub compression_type: u8,
    pub checksum_type: u8,
    pub format_version: u16,
    pub magic: u32,
}

struct ColumnarFileIndex {
    tables: Vec<TableMeta>,
}

enum HandleIndex {
    Int(IntHandleIndex),
    Common(CommonHandleIndex),
}

struct IntHandleIndex(Vec<i64>);

struct CommonHandleIndex {
    data: Bytes,
    offsets: Vec<u32>,
}

struct TableMeta {
    table_id: u64,
    row_count: u32,
    handle_index: HandleIndex,
    handle_column: ColumnMeta,
    version_column: ColumnMeta,
    max_version: u64,
    del_mark_bitmap: Bytes,
    columns: HashMap<i32, ColumnMeta>,
    old_meta: Option<Box<TableMeta>>,
}

pub struct ColumnMeta {
    pub(crate) col_info: ColumnInfo,
    pub(crate) fixed_size: u32,
    pub(crate) nullable: bool,
    // The length is number_of_packs + 1, the last element is the end offset of the last pack.
    pub(crate) pack_offsets: Vec<u32>,
    // table level min-max, contains just two values, can be used to filter the whole file.
    pub(crate) min_max: Option<ColumnBuffer>,
}

impl ColumnMeta {
    pub(crate) fn new(col_info: ColumnInfo, need_min_max: bool) -> Self {
        let col_id = col_info.get_column_id() as i32;
        let fixed_size = get_fixed_size(&col_info);
        let nullable = col_info.get_flag() as u32 & FieldTypeFlag::NOT_NULL.bits() == 0;
        let min_max = need_min_max.then(|| ColumnBuffer::new(col_id, fixed_size, nullable));
        Self {
            col_info,
            fixed_size,
            nullable,
            pack_offsets: vec![0],
            min_max,
        }
    }
}

pub struct ColumnarFile {
    core: Arc<ColumnarFileCore>,
}

struct ColumnarFileCore {
    file: Arc<dyn File>,
    smallest_key: Vec<u8>,
    biggest_key: Vec<u8>,
    tables: HashMap<i64, TableMeta>,
}

pub(crate) struct ColumnBuffer {
    pub(crate) col_id: i32,
    pub(crate) fixed_size: u32,
    pub(crate) nullable: bool,
    pub(crate) data_buf: Vec<u8>,
    pub(crate) offsets: Vec<u32>,
    pub(crate) nulls: Vec<u8>,
}

impl ColumnBuffer {
    pub(crate) fn new(col_id: i32, fixed_size: u32, nullable: bool) -> Self {
        let offsets = if fixed_size > 0 { vec![] } else { vec![0] };
        Self {
            col_id,
            fixed_size,
            nullable,
            data_buf: vec![],
            offsets,
            nulls: vec![],
        }
    }

    pub fn length(&self) -> usize {
        if self.fixed_size > 0 {
            self.data_buf.len() / self.fixed_size as usize
        } else {
            self.offsets.len() - 1
        }
    }

    pub fn reset(&mut self) {
        if self.fixed_size == 0 {
            self.offsets.truncate(1);
        }
        self.data_buf.truncate(0);
        self.nulls.truncate(0);
    }

    pub(crate) fn push_null(&mut self) {
        if self.fixed_size > 0 {
            self.data_buf
                .resize(self.data_buf.len() + self.fixed_size as usize, 0);
        } else {
            self.offsets.push(self.data_buf.len() as u32);
        }
        self.nulls.push(1);
    }

    pub(crate) fn push_value(&mut self, data: &[u8]) {
        self.data_buf.extend_from_slice(data);
        if self.fixed_size == 0 {
            self.offsets.push(self.data_buf.len() as u32);
        } else {
            debug_assert_eq!(data.len() as u32, self.fixed_size);
        }
        if self.nullable {
            self.nulls.push(0);
        }
    }

    pub(crate) fn get_non_fixed_not_null_value(&self, idx: usize) -> &[u8] {
        debug_assert!(!self.nullable && self.fixed_size == 0);
        let start = self.offsets[idx] as usize;
        let end = self.offsets[idx + 1] as usize;
        &self.data_buf[start..end]
    }

    pub(crate) fn append(&mut self, other: &ColumnBuffer, row_offset: usize, count: usize) {
        if self.fixed_size > 0 {
            let other_data_offset = row_offset * self.fixed_size as usize;
            let other_data_end_offset = (row_offset + count) * self.fixed_size as usize;
            self.data_buf
                .extend_from_slice(&other.data_buf[other_data_offset..other_data_end_offset]);
        } else {
            let other_data_offset = other.offsets[row_offset] as usize;
            let other_data_end_offset = other.offsets[row_offset + count] as usize;
            let data_base_offset = self.data_buf.len() as u32;
            self.data_buf
                .extend_from_slice(&other.data_buf[other_data_offset..other_data_end_offset]);
            for i in row_offset..row_offset + count {
                let data_offset_delta = other.offsets[i] - other_data_offset as u32;
                let data_offset = data_base_offset + data_offset_delta;
                self.offsets.push(data_offset);
            }
        }
        self.nulls
            .extend_from_slice(&other.nulls[row_offset..row_offset + count]);
    }

    pub(crate) fn append_fixed_slice<T: bytemuck::NoUninit>(&mut self, data: &[T]) {
        assert_eq!(self.fixed_size as usize, std::mem::size_of::<T>());
        self.data_buf.extend_from_slice(bytemuck::cast_slice(data));
        self.nulls.resize(self.nulls.len() + data.len(), 0);
    }
}

pub struct Block {
    pub(crate) int_handles: Vec<i64>,
    pub(crate) common_handles: ColumnBuffer,
    pub(crate) versions: Vec<u64>,
    pub(crate) columns: Vec<ColumnBuffer>,
}

impl Block {
    pub(crate) fn next_old_version_offset(&self, idx: usize) -> usize {
        let mut offset = idx + 1;
        if !self.int_handles.is_empty() {
            while offset < self.int_handles.len()
                && self.int_handles[offset - 1] != self.int_handles[offset]
            {
                offset += 1;
            }
        } else {
            let length = self.common_handles.length();
            while offset < length
                && self.common_handles.get_non_fixed_not_null_value(offset - 1)
                    != self.common_handles.get_non_fixed_not_null_value(offset)
            {
                offset += 1;
            }
        }
        offset
    }

    pub(crate) fn next_new_version_offset(&self, idx: usize) -> usize {
        let mut offset = idx + 1;
        if !self.int_handles.is_empty() {
            while offset < self.int_handles.len()
                && self.int_handles[offset - 1] == self.int_handles[offset]
            {
                offset += 1;
            }
        } else {
            let length = self.common_handles.length();
            while offset < length
                && self.common_handles.get_non_fixed_not_null_value(offset - 1)
                    == self.common_handles.get_non_fixed_not_null_value(offset)
            {
                offset += 1;
            }
        }
        offset
    }
}

pub(crate) fn get_fixed_size(col_info: &ColumnInfo) -> u32 {
    let tp = FieldTypeTp::from_u8(col_info.get_tp() as u8).unwrap();
    match tp {
        FieldTypeTp::Tiny
        | FieldTypeTp::Short
        | FieldTypeTp::Int24
        | FieldTypeTp::Long
        | FieldTypeTp::Float => 4,
        FieldTypeTp::Double
        | FieldTypeTp::Timestamp
        | FieldTypeTp::LongLong
        | FieldTypeTp::Date
        | FieldTypeTp::Duration
        | FieldTypeTp::Year
        | FieldTypeTp::DateTime
        | FieldTypeTp::NewDate => 8,
        FieldTypeTp::NewDecimal => 40,
        _ => 0,
    }
}

pub(crate) fn get_nullable(col_info: &ColumnInfo) -> bool {
    col_info.get_flag() as u32 & FieldTypeFlag::NOT_NULL.bits() == 0
}

pub(crate) fn get_unsigned(col_info: &ColumnInfo) -> bool {
    col_info.get_flag() as u32 & FieldTypeFlag::UNSIGNED.bits() == 1
}
