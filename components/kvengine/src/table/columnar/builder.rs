// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use bytes::{BufMut, Bytes};
use tidb_query_datatype::{Collation, FieldTypeFlag, FieldTypeTp};
use tipb::ColumnInfo;

use crate::table::{
    columnar::columnar::{
        get_fixed_size, Block, ColumnBuffer, ColumnMeta, Schema, HANDLE_COL_ID, VERSION_COL_ID,
    },
    sstable::LZ4_COMPRESSION,
};
use crate::table::columnar::columnar::{get_nullable, get_unsigned};

const PACK_MAX_ROW_COUNT: usize = 8192;
const PACK_FORMAT: u16 = 1;
const ENCODING_TYPE_NONE: u8 = 0;
const MAX_COLUMNAR_LEVEL: usize = 2;

pub fn new_version_column_info() -> ColumnInfo {
    let mut col_info = ColumnInfo::new();
    col_info.set_column_id(VERSION_COL_ID as i64);
    col_info.set_tp(FieldTypeTp::LongLong as i32);
    let flag = FieldTypeFlag::UNSIGNED.bits() | FieldTypeFlag::NOT_NULL.bits();
    col_info.set_flag(flag as i32);
    col_info
}

pub fn new_int_handle_column_info() -> ColumnInfo {
    let mut col_info = ColumnInfo::new();
    col_info.set_column_id(HANDLE_COL_ID as i64);
    col_info.set_tp(FieldTypeTp::LongLong as i32);
    col_info.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
    col_info
}

pub fn new_common_handle_column_info() -> ColumnInfo {
    let mut col_info = ColumnInfo::new();
    col_info.set_column_id(HANDLE_COL_ID as i64);
    col_info.set_tp(FieldTypeTp::VarChar as i32);
    col_info.set_collation(Collation::Binary as i32);
    col_info.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
    col_info
}

pub struct ColumnarFileBuilder {
    file_id: u64,
    tables: Vec<ColumnarTableBuilder>,
}

impl ColumnarFileBuilder {
    pub fn new(file_id: u64) -> Self {
        ColumnarFileBuilder {
            file_id,
            tables: vec![],
        }
    }

    pub fn add_table(&mut self, table: ColumnarTableBuilder) {
        self.tables.push(table);
    }

    pub fn build(&self) -> Bytes {
        Bytes::new()
    }
}

pub struct ColumnarTableBuilder {
    schema: Schema,
    handle_builder: ColumnarColumnBuilder,
    version_builder: ColumnarColumnBuilder,
    column_builders: Vec<ColumnarColumnBuilder>,
    pack_max_row_count: usize,
    pack_row_count: usize,
    handle_index: ColumnBuffer,
    level: usize,
    is_old: bool,
    old_builder: Option<Box<ColumnarTableBuilder>>,
}

impl ColumnarTableBuilder {
    pub fn new(schema: Schema, pack_max_row_count: usize, level: usize, is_old: bool) -> Self {
        let mut column_builders = vec![];
        let need_min_max = level == MAX_COLUMNAR_LEVEL && !is_old;
        for col_info in &schema.columns {
            let col_builder = ColumnarColumnBuilder::new(col_info.clone(), need_min_max);
            column_builders.push(col_builder);
        }
        let handle_col_info = schema.handle_column.clone();
        let handle_index = ColumnBuffer::new(
            handle_col_info.get_column_id() as i32,
            get_fixed_size(&handle_col_info),
            false,
        );
        let handle_builder = ColumnarColumnBuilder::new(handle_col_info, need_min_max);
        let version_builder = ColumnarColumnBuilder::new(new_version_column_info(), need_min_max);
        Self {
            schema,
            handle_builder,
            version_builder,
            column_builders,
            pack_max_row_count,
            pack_row_count: 0,
            handle_index,
            level,
            is_old,
            old_builder: None,
        }
    }
}

impl ColumnarTableBuilder {
    pub(crate) fn add_block(&mut self, block: &Block) {
        // can not be called on old builder.
        debug_assert!(!self.is_old);
        let mut current_offset = 0;
        let end_offset = block.columns[0].length();
        while current_offset < end_offset {
            let current_end_offset = block.next_old_version_offset(current_offset);
            self.append_block(block, current_offset, current_end_offset);
            current_offset = current_end_offset;
            if current_offset == end_offset {
                break;
            }
            let mut old_builder = self.old_builder.take().unwrap_or(Box::new(Self::new(
                self.schema.clone(),
                self.pack_max_row_count,
                self.level,
                true,
            )));
            let old_end_offset = block.next_new_version_offset(current_offset);
            old_builder.append_block(block, current_offset, old_end_offset);
            current_offset = old_end_offset;
            self.old_builder = Some(old_builder);
        }
    }

    fn append_block(&mut self, block: &Block, start_offset: usize, end_offset: usize) {
        let mut current_offset = start_offset;
        while current_offset < end_offset {
            let pack_remain = self.pack_max_row_count - self.pack_row_count;
            let current_end_offset = std::cmp::min(end_offset, current_offset + pack_remain);
            for (i, col_buf) in block.columns.iter().enumerate() {
                let col_builder = &mut self.column_builders[i];
                col_builder
                    .pack_buffer
                    .append(col_buf, current_offset, current_end_offset);
            }
            self.version_builder
                .pack_buffer
                .append_fixed_slice(&block.versions[current_offset..current_end_offset]);
            if self.handle_builder.col_meta.fixed_size == 0 {
                self.handle_builder.pack_buffer.append(
                    &block.common_handles,
                    current_offset,
                    current_end_offset,
                );
            } else {
                self.handle_builder
                    .pack_buffer
                    .append_fixed_slice(&block.int_handles[current_offset..current_end_offset]);
            }
            let append_row_count = current_end_offset - current_offset;
            self.pack_row_count += append_row_count;
            if self.pack_row_count >= self.pack_max_row_count {
                self.finish_pack();
            }
        }
    }

    fn finish_pack(&mut self) {
        if self.pack_row_count > 0 {
            let handle_val = self.handle_builder.pack_buffer.get_non_fixed_not_null_value(0);
            self.handle_index.push_value(handle_val);
            self.handle_builder.finish_pack(&self.schema.handle_column);
            self.version_builder
                .finish_pack(&self.schema.version_column);
            for (i, col_info) in self.schema.columns.iter().enumerate() {
                let col_builder = &mut self.column_builders[i];
                col_builder.finish_pack(col_info);
            }
            self.pack_row_count = 0;
        }
    }

    pub(crate) fn build(&mut self) -> Bytes {
        self.finish_pack();

        Bytes::new()
    }
}

pub struct ColumnarColumnBuilder {
    col_meta: ColumnMeta,
    pack_buffer: ColumnBuffer,
    uncompressed_buf: Vec<u8>,
    compressed_buf: Vec<u8>,
    compressed_packs: Vec<Vec<u8>>,
}

impl ColumnarColumnBuilder {
    pub(crate) fn new(col_info: ColumnInfo, need_min_max: bool) -> Self {
        let col_id = col_info.get_column_id() as i32;
        let col_meta = ColumnMeta::new(col_info, need_min_max);
        let buffer = ColumnBuffer::new(col_id, col_meta.fixed_size, col_meta.nullable);
        Self {
            col_meta,
            pack_buffer: buffer,
            uncompressed_buf: vec![],
            compressed_buf: vec![],
            compressed_packs: vec![],
        }
    }

    fn finish_pack(&mut self, col_info: &ColumnInfo) {
        self.uncompressed_buf.clear();
        self.uncompressed_buf
            .put_u32_le(self.pack_buffer.length() as u32);
        if self.pack_buffer.fixed_size == 0 {
            self.uncompressed_buf
                .extend_from_slice(bytemuck::cast_slice(&self.pack_buffer.offsets));
        }
        self.uncompressed_buf
            .extend_from_slice(&self.pack_buffer.data_buf);
        self.uncompressed_buf
            .extend_from_slice(&self.pack_buffer.nulls);
        if let Some(mut min_max) = self.col_meta.min_max.take() {
            if let Some((min, max)) = self.compute_min_max(col_info) {
                min_max.push_value(&min);
                min_max.push_value(&max);
            } else {
                min_max.push_null();
                min_max.push_null();
            }
            self.col_meta.min_max = Some(min_max);
        }
        let pack = self.compress_pack();
        let total_len = self.col_meta.pack_offsets.last().cloned().unwrap();
        self.col_meta
            .pack_offsets
            .push(total_len + pack.len() as u32);
        self.compressed_packs.push(pack);
        self.pack_buffer.reset();
    }

    fn compress_pack(&mut self) -> Vec<u8> {
        let compress_bound: i32 =
            unsafe { lz4::liblz4::LZ4_compressBound(self.uncompressed_buf.len() as i32) };
        self.compressed_buf.resize(compress_bound as usize + 4, 0);
        let size = lz4::block::compress_to_buffer(
            &self.uncompressed_buf,
            None,
            true,
            &mut self.compressed_buf,
        )
        .unwrap();
        let mut compressed_pack = Vec::with_capacity(size + 4 + 4);
        compressed_pack.extend_from_slice(&self.compressed_buf[..size]);
        compressed_pack.put_u8(ENCODING_TYPE_NONE);
        compressed_pack.put_u8(LZ4_COMPRESSION);
        compressed_pack.put_u16_le(PACK_FORMAT);
        let checksum = crc32fast::hash(&compressed_pack);
        compressed_pack.put_u32_le(checksum);
        compressed_pack
    }

    fn compute_min_max(&self, col_info: &ColumnInfo) -> Option<(Vec<u8>, Vec<u8>)> {
        let tp = FieldTypeTp::from_u8(col_info.get_tp() as u8).unwrap();
        let is_unsigned = get_unsigned(col_info);
        if self.pack_buffer.nullable && self.pack_buffer.nulls.iter().all(|&x| x == 1) {
            return None;
        }
        debug_assert!(self.pack_buffer.length() > 0);
        match tp {
            FieldTypeTp::Unspecified => {}
            FieldTypeTp::Float => {
                return self.compute_min_max_fixed::<f32>().map(|(min, max)| {
                    (
                        min.to_le_bytes().to_vec(),
                        max.to_le_bytes().to_vec(),
                    )
                });
            }
            FieldTypeTp::Double => {
                return self.compute_min_max_fixed::<f64>().map(|(min, max)| {
                    (
                        min.to_le_bytes().to_vec(),
                        max.to_le_bytes().to_vec(),
                    )
                });
            }
            FieldTypeTp::Null => {}
            FieldTypeTp::Tiny | FieldTypeTp::Short | FieldTypeTp::Int24 | FieldTypeTp::Long => {
                return if is_unsigned {
                    self.compute_min_max_fixed::<u32>().map(|(min, max)| {
                        (
                            min.to_le_bytes().to_vec(),
                            max.to_le_bytes().to_vec(),
                        )
                    })
                } else {
                    self.compute_min_max_fixed::<i32>().map(|(min, max)| {
                        (
                            min.to_le_bytes().to_vec(),
                            max.to_le_bytes().to_vec(),
                        )
                    })
                };
            }
            FieldTypeTp::LongLong
            | FieldTypeTp::Timestamp
            | FieldTypeTp::DateTime
            | FieldTypeTp::Date
            | FieldTypeTp::Year
            | FieldTypeTp::NewDate
            | FieldTypeTp::Duration => {
                return if is_unsigned {
                    self.compute_min_max_fixed::<u64>().map(|(min, max)| {
                        (
                            min.to_le_bytes().to_vec(),
                            max.to_le_bytes().to_vec(),
                        )
                    })
                } else {
                    self.compute_min_max_fixed::<i64>().map(|(min, max)| {
                        (
                            min.to_le_bytes().to_vec(),
                            max.to_le_bytes().to_vec(),
                        )
                    })
                };
            }
            FieldTypeTp::VarChar => {}
            FieldTypeTp::Bit => {}
            FieldTypeTp::Json => {}
            FieldTypeTp::NewDecimal => {}
            FieldTypeTp::Enum => {}
            FieldTypeTp::Set => {}
            FieldTypeTp::TinyBlob => {}
            FieldTypeTp::MediumBlob => {}
            FieldTypeTp::LongBlob => {}
            FieldTypeTp::Blob => {}
            FieldTypeTp::VarString => {}
            FieldTypeTp::String => {}
            FieldTypeTp::Geometry => {}
            FieldTypeTp::TiDbVectorFloat32 => {}
        }
        None
    }

    fn compute_min_max_fixed<T: bytemuck::AnyBitPattern + PartialOrd>(&self) -> Option<(T, T)> {
        let val_slice: &[T] = bytemuck::cast_slice(&self.pack_buffer.data_buf);
        let mut min_val = None;
        let mut max_val = None;
        for (i, val) in val_slice.iter().enumerate() {
            if self.pack_buffer.nullable && self.pack_buffer.nulls[i] == 1 {
                continue;
            }
            if min_val.is_none() {
                min_val = Some(*val);
                max_val = Some(*val);
                continue;
            }
            if min_val.unwrap() > *val {
                min_val = Some(*val);
            }
            if max_val.unwrap() < *val {
                max_val = Some(*val);
            }
        }
        if min_val.is_none() {
            return None;
        }
        return Some((
            min_val.unwrap(),
            max_val.unwrap(),
        ));
    }
}
