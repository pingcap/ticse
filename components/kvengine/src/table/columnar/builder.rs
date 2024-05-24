// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{cmp::max, mem};

use bytes::{Buf, BufMut};
use tidb_query_datatype::{
    codec::table::{encode_common_handle_for_test, encode_row_key},
    Collation, FieldTypeFlag, FieldTypeTp,
};
use tipb::ColumnInfo;

use crate::table::{
    columnar::columnar::{
        compress_pack, get_fixed_size, get_unsigned, Block, ColumnBuffer, ColumnMeta,
        ColumnarFileFooter, PackOffsets, Schema, COLUMNAR_MAGIC, HANDLE_COL_ID, VERSION_COL_ID,
    },
    sstable::LZ4_COMPRESSION,
    ChecksumType,
};

const PACK_MAX_ROW_COUNT: usize = 8192;
pub const PACK_FORMAT: u16 = 1;
pub const ENCODING_TYPE_NONE: u16 = 0;
const MAX_COLUMNAR_LEVEL: usize = 2;

pub const PROP_KEY_SMALLEST: &str = "smallest";
pub const PROP_KEY_BIGGEST: &str = "biggest";
pub const PROP_KEY_MAX_VERSION: &str = "max_ver";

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

#[derive(Debug)]
pub(crate) struct TableOffset {
    pub(crate) table_id: i64,
    pub(crate) offset: u32,
    pub(crate) index_offset: u32,
    pub(crate) end_offset: u32,
}

impl TableOffset {
    fn new(table_id: i64, offset: usize, data_sizes: DataSizeTuple) -> Self {
        let index_offset = offset + data_sizes.packs_data_size + data_sizes.old_packs_data_size;
        let end_offset = index_offset + data_sizes.index_size;
        Self {
            table_id,
            offset: offset as u32,
            index_offset: index_offset as u32,
            end_offset: end_offset as u32,
        }
    }

    pub(crate) fn parse(mut buf: &[u8]) -> Self {
        let table_id = buf.get_i64_le();
        let offset = buf.get_u32_le();
        let index_offset = buf.get_u32_le();
        let end_offset = buf.get_u32_le();
        TableOffset {
            table_id,
            offset,
            index_offset,
            end_offset,
        }
    }

    pub(crate) fn compute_size() -> usize {
        20
    }

    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        buf.put_i64_le(self.table_id);
        buf.put_u32_le(self.offset);
        buf.put_u32_le(self.index_offset);
        buf.put_u32_le(self.end_offset);
    }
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

    pub fn build(&mut self) -> Vec<u8> {
        self.tables
            .sort_by(|a, b| a.schema.table_id.cmp(&b.schema.table_id));
        let mut tables_offsets = vec![];
        let mut total_size = 0;
        for table in &mut self.tables {
            table.finish_table();
            let table_size = table.compute_size();
            let sum_table_size =
                table_size.packs_data_size + table_size.old_packs_data_size + table_size.index_size;
            let table_offset = TableOffset::new(table.schema.table_id, total_size, table_size);
            tables_offsets.push(table_offset);
            total_size += sum_table_size;
        }
        let mut property_buf = vec![];
        let (smallest, biggest) = self.build_smallest_biggest();
        Self::add_property(&mut property_buf, PROP_KEY_SMALLEST.as_bytes(), &smallest);
        Self::add_property(&mut property_buf, PROP_KEY_BIGGEST.as_bytes(), &biggest);
        total_size += property_buf.len();
        total_size += tables_offsets.len() * TableOffset::compute_size();
        total_size += ColumnarFileFooter::compute_size();
        let mut file_buffer = Vec::with_capacity(total_size);
        for tbl in &mut self.tables {
            tbl.build(&mut file_buffer);
        }
        file_buffer.extend_from_slice(&property_buf);
        for table_offset in &tables_offsets {
            table_offset.write_to(&mut file_buffer);
        }
        let footer = ColumnarFileFooter {
            number_tables: self.tables.len() as u32,
            properties_size: property_buf.len() as u32,
            compression_type: LZ4_COMPRESSION,
            checksum_type: ChecksumType::Crc32.value(),
            format_version: 1,
            magic: COLUMNAR_MAGIC,
        };
        footer.write_to(&mut file_buffer);
        file_buffer
    }

    fn build_smallest_biggest(&self) -> (Vec<u8>, Vec<u8>) {
        let first_table = self.tables.first().unwrap();
        let smallest_table_id = first_table.schema.table_id;
        let smallest_is_int_handle = first_table.handle_builder.col_meta.fixed_size > 0;
        let smallest_key = if smallest_is_int_handle {
            let smallest_int_handle = first_table.min_handle.as_slice().get_i64_le();
            encode_row_key(smallest_table_id, smallest_int_handle)
        } else {
            encode_common_handle_for_test(smallest_table_id, &first_table.min_handle)
        };
        let last_table = self.tables.last().unwrap();
        let biggest_table_id = last_table.schema.table_id;
        let biggest_is_int_handle = last_table.handle_builder.col_meta.fixed_size > 0;
        let biggest_key = if biggest_is_int_handle {
            let biggest_int_handle = last_table.max_handle.as_slice().get_i64_le();
            encode_row_key(biggest_table_id, biggest_int_handle)
        } else {
            encode_common_handle_for_test(biggest_table_id, &last_table.max_handle)
        };
        (smallest_key, biggest_key)
    }

    fn add_property(buf: &mut Vec<u8>, key: &[u8], val: &[u8]) {
        buf.put_u16_le(key.len() as u16);
        buf.extend_from_slice(key);
        buf.put_u32_le(val.len() as u32);
        buf.extend_from_slice(val);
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
    compressed_handle_index: Vec<u8>,
    old_pack_row_count: usize,
    old_handle_index: ColumnBuffer,
    old_compressed_handle_index: Vec<u8>,
    max_version: u64,
    min_handle: Vec<u8>,
    max_handle: Vec<u8>,
}

impl ColumnarTableBuilder {
    pub fn new(schema: Schema, pack_max_row_count: usize, need_min_max: bool) -> Self {
        let mut column_builders = vec![];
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
        let old_handle_index = ColumnBuffer::new(
            handle_col_info.get_column_id() as i32,
            get_fixed_size(&handle_col_info),
            false,
        );
        let handle_builder = ColumnarColumnBuilder::new(handle_col_info, false);
        let version_builder = ColumnarColumnBuilder::new(new_version_column_info(), false);
        Self {
            schema,
            handle_builder,
            version_builder,
            column_builders,
            pack_max_row_count,
            pack_row_count: 0,
            handle_index,
            compressed_handle_index: vec![],
            old_pack_row_count: 0,
            old_handle_index,
            old_compressed_handle_index: vec![],
            max_version: 0,
            min_handle: vec![],
            max_handle: vec![],
        }
    }
}

impl ColumnarTableBuilder {
    pub(crate) fn add_block(&mut self, block: &Block) {
        let mut current_offset = 0;
        let end_offset = block.columns[0].length();
        while current_offset < end_offset {
            let current_end_offset = block.next_old_version_offset(current_offset);
            self.append_block(block, current_offset, current_end_offset);
            current_offset = current_end_offset;
            if current_offset == end_offset {
                break;
            }
            let old_end_offset = block.next_new_version_offset(current_offset);
            self.append_old_block(block, current_offset, old_end_offset);
            current_offset = old_end_offset;
        }
    }

    fn append_block(&mut self, block: &Block, start_offset: usize, end_offset: usize) {
        let mut current_offset = start_offset;
        while current_offset < end_offset {
            let pack_remain = self.pack_max_row_count - self.pack_row_count;
            let current_end_offset = std::cmp::min(end_offset, current_offset + pack_remain);
            self.handle_builder.pack_buffer.append(
                &block.handles,
                current_offset,
                current_end_offset,
            );
            self.version_builder.pack_buffer.append(
                &block.versions,
                current_offset,
                current_end_offset,
            );
            for (i, col_buf) in block.columns.iter().enumerate() {
                let col_builder = &mut self.column_builders[i];
                col_builder
                    .pack_buffer
                    .append(col_buf, current_offset, current_end_offset);
            }
            let append_row_count = current_end_offset - current_offset;
            self.pack_row_count += append_row_count;
            if self.pack_row_count >= self.pack_max_row_count {
                self.finish_pack();
            }
            current_offset = current_end_offset;
        }
        self.max_version = max(self.max_version, block.max_version());
    }

    fn append_old_block(&mut self, block: &Block, start_offset: usize, end_offset: usize) {
        let mut current_offset = start_offset;
        while current_offset < end_offset {
            let pack_remain = self.pack_max_row_count - self.old_pack_row_count;
            let current_end_offset = std::cmp::min(end_offset, current_offset + pack_remain);
            self.handle_builder.old_pack_buffer.append(
                &block.handles,
                current_offset,
                current_end_offset,
            );
            self.version_builder.old_pack_buffer.append(
                &block.versions,
                current_offset,
                current_end_offset,
            );
            for (i, col_buf) in block.columns.iter().enumerate() {
                let col_builder = &mut self.column_builders[i];
                col_builder
                    .old_pack_buffer
                    .append(col_buf, current_offset, current_end_offset);
            }

            let append_row_count = current_end_offset - current_offset;
            self.old_pack_row_count += append_row_count;
            if self.old_pack_row_count >= self.pack_max_row_count {
                self.finish_old_pack();
            }
            current_offset = current_end_offset;
        }
    }

    fn finish_pack(&mut self) {
        if self.pack_row_count > 0 {
            let handle_val = self.handle_builder.pack_buffer.get_not_null_value(0);
            self.handle_index.push_value(handle_val);
            self.handle_builder.finish_pack();
            self.version_builder.finish_pack();
            for col_builder in &mut self.column_builders {
                col_builder.finish_pack();
            }
            self.pack_row_count = 0;
        }
    }

    fn finish_old_pack(&mut self) {
        if self.old_pack_row_count > 0 {
            let handle_val = self.handle_builder.old_pack_buffer.get_not_null_value(0);
            self.old_handle_index.push_value(handle_val);
            self.handle_builder.finish_old_pack();
            self.version_builder.finish_old_pack();
            for col_builder in &mut self.column_builders {
                col_builder.finish_old_pack();
            }
            self.old_pack_row_count = 0;
        }
    }

    pub(crate) fn finish_table(&mut self) {
        self.finish_pack();
        self.min_handle = self.handle_index.get_not_null_value(0).to_vec();
        // The last uncompressed pack is still in uncompressed_buf.
        // We use it to get the max handle.
        self.handle_builder
            .pack_buffer
            .parse(&self.handle_builder.uncompressed_buf);
        self.max_handle = self
            .handle_builder
            .pack_buffer
            .get_not_null_value(self.handle_builder.pack_buffer.length() - 1)
            .to_vec();
        // Use the handle builder to build handle index.
        mem::swap(&mut self.handle_builder.pack_buffer, &mut self.handle_index);
        self.handle_builder.fill_uncompressed_buf();
        self.compressed_handle_index = self.handle_builder.compress_pack();
        if self.old_handle_index.length() > 0 {
            mem::swap(
                &mut self.handle_builder.pack_buffer,
                &mut self.old_handle_index,
            );
            self.handle_builder.fill_uncompressed_buf();
            self.old_compressed_handle_index = self.handle_builder.compress_pack();
        }
        for col_builder in &mut self.column_builders {
            col_builder.finish_min_max_pack();
        }
    }

    pub(crate) fn compute_size(&self) -> DataSizeTuple {
        let mut total_size = DataSizeTuple::default();
        let handle_col_size = self.handle_builder.compute_size();
        total_size.add(handle_col_size);
        let version_col_size = self.version_builder.compute_size();
        total_size.add(version_col_size);
        for col_builder in &self.column_builders {
            let col_size = col_builder.compute_size();
            total_size.add(col_size);
        }
        total_size.index_size += 4 + self.compressed_handle_index.len();
        total_size.index_size += 4 + self.old_compressed_handle_index.len();
        // num columns(4) | max_version(8) | table properties size(4)
        total_size.index_size += 16;
        total_size
    }

    pub(crate) fn build(&mut self, output_buf: &mut Vec<u8>) {
        // pack data part:
        self.handle_builder
            .col_meta
            .pack_offsets
            .update_base(output_buf.len() as u32);
        for pack in &self.handle_builder.compressed_packs {
            output_buf.extend_from_slice(pack);
        }

        self.version_builder
            .col_meta
            .pack_offsets
            .update_base(output_buf.len() as u32);
        for pack in &self.version_builder.compressed_packs {
            output_buf.extend_from_slice(pack);
        }

        for column in &mut self.column_builders {
            column
                .col_meta
                .pack_offsets
                .update_base(output_buf.len() as u32);
            for pack in &column.compressed_packs {
                output_buf.extend_from_slice(pack);
            }
        }

        // old pack data part:
        if !self.handle_builder.compressed_old_packs.is_empty() {
            self.handle_builder
                .col_meta
                .old_pack_offsets
                .as_mut()
                .unwrap()
                .update_base(output_buf.len() as u32);
            for pack in &self.handle_builder.compressed_old_packs {
                output_buf.extend_from_slice(pack);
            }
            self.version_builder
                .col_meta
                .old_pack_offsets
                .as_mut()
                .unwrap()
                .update_base(output_buf.len() as u32);
            for pack in &self.version_builder.compressed_old_packs {
                output_buf.extend_from_slice(pack);
            }
            for column in &mut self.column_builders {
                column
                    .col_meta
                    .old_pack_offsets
                    .as_mut()
                    .unwrap()
                    .update_base(output_buf.len() as u32);
                for pack in &column.compressed_old_packs {
                    output_buf.extend_from_slice(pack);
                }
            }
        }

        // index part:
        let start_len = output_buf.len();
        let num_columns = self.column_builders.len() as u32 + 2;
        output_buf.put_u32_le(num_columns);
        self.handle_builder.col_meta.write_to(output_buf);
        self.version_builder.col_meta.write_to(output_buf);
        for column in &mut self.column_builders {
            column.col_meta.write_to(output_buf);
        }
        output_buf.put_u32_le(self.compressed_handle_index.len() as u32);
        output_buf.extend_from_slice(&self.compressed_handle_index);
        output_buf.put_u32_le(self.old_compressed_handle_index.len() as u32);
        output_buf.extend_from_slice(&self.old_compressed_handle_index);
        output_buf.put_u64_le(self.max_version);
        output_buf.put_u32_le(0);
    }
}

pub struct ColumnarColumnBuilder {
    col_meta: ColumnMeta,
    pack_buffer: ColumnBuffer,
    old_pack_buffer: ColumnBuffer,
    uncompressed_buf: Vec<u8>,
    compressed_buf: Vec<u8>,
    compressed_packs: Vec<Vec<u8>>,
    compressed_old_packs: Vec<Vec<u8>>,
}

#[derive(Default, Copy, Clone, Debug)]
pub(crate) struct DataSizeTuple {
    packs_data_size: usize,
    old_packs_data_size: usize,
    index_size: usize,
}

impl DataSizeTuple {
    pub fn add(&mut self, other: Self) {
        self.packs_data_size += other.packs_data_size;
        self.old_packs_data_size += other.old_packs_data_size;
        self.index_size += other.index_size;
    }
}

impl ColumnarColumnBuilder {
    pub(crate) fn new(col_info: ColumnInfo, need_min_max: bool) -> Self {
        let col_id = col_info.get_column_id() as i32;
        let col_meta = ColumnMeta::new(col_info, need_min_max);
        let buffer = ColumnBuffer::new(col_id, col_meta.fixed_size, col_meta.nullable);
        let old_buffer = ColumnBuffer::new(col_id, col_meta.fixed_size, col_meta.nullable);
        Self {
            col_meta,
            pack_buffer: buffer,
            old_pack_buffer: old_buffer,
            uncompressed_buf: vec![],
            compressed_buf: vec![],
            compressed_packs: vec![],
            compressed_old_packs: vec![],
        }
    }

    fn finish_pack(&mut self) {
        self.fill_uncompressed_buf();
        if let Some(mut min_max) = self.col_meta.min_max.take() {
            if let Some((min, max)) = self.compute_min_max() {
                min_max.push_value(&min);
                min_max.push_value(&max);
            } else {
                min_max.push_null();
                min_max.push_null();
            }
            self.col_meta.min_max = Some(min_max);
        }
        let pack = self.compress_pack();
        let total_len = self.col_meta.pack_offsets.end_offset();
        self.col_meta
            .pack_offsets
            .push(total_len + pack.len() as u32);
        self.compressed_packs.push(pack);
        self.pack_buffer.reset();
    }

    fn finish_old_pack(&mut self) {
        if self.old_pack_buffer.length() == 0 {
            return;
        }
        self.old_fill_uncompressed_buf();
        let pack = self.compress_pack();
        let old_pack_offsets = self
            .col_meta
            .old_pack_offsets
            .get_or_insert(PackOffsets::new());
        let total_len = old_pack_offsets.end_offset();
        old_pack_offsets.push(total_len + pack.len() as u32);
        self.compressed_old_packs.push(pack);
        self.old_pack_buffer.reset();
    }

    fn fill_uncompressed_buf(&mut self) {
        self.pack_buffer.write_to(&mut self.uncompressed_buf);
    }

    fn old_fill_uncompressed_buf(&mut self) {
        self.old_pack_buffer.write_to(&mut self.uncompressed_buf);
    }

    fn compress_pack(&mut self) -> Vec<u8> {
        compress_pack(&self.uncompressed_buf, &mut self.compressed_buf)
    }

    fn finish_min_max_pack(&mut self) {
        if let Some(min_max_buf) = self.col_meta.min_max.take() {
            self.pack_buffer = min_max_buf;
            self.fill_uncompressed_buf();
            let compressed_buf = self.compress_pack();
            self.col_meta.compressed_min_max_pack = compressed_buf;
        }
    }

    fn compute_min_max(&self) -> Option<(Vec<u8>, Vec<u8>)> {
        let tp = FieldTypeTp::from_u8(self.col_meta.col_info.get_tp() as u8).unwrap();
        let is_unsigned = get_unsigned(&self.col_meta.col_info);
        if self.pack_buffer.nullable && self.pack_buffer.nulls.iter().all(|&x| x == 1) {
            return None;
        }
        debug_assert!(self.pack_buffer.length() > 0);
        match tp {
            FieldTypeTp::Unspecified => {}
            FieldTypeTp::Float => {
                return self
                    .compute_min_max_fixed::<f32>()
                    .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()));
            }
            FieldTypeTp::Double => {
                return self
                    .compute_min_max_fixed::<f64>()
                    .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()));
            }
            FieldTypeTp::Null => {}
            FieldTypeTp::Tiny | FieldTypeTp::Short | FieldTypeTp::Int24 | FieldTypeTp::Long => {
                return if is_unsigned {
                    self.compute_min_max_fixed::<u32>()
                        .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
                } else {
                    self.compute_min_max_fixed::<i32>()
                        .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
                };
            }
            FieldTypeTp::LongLong => {
                return if is_unsigned {
                    self.compute_min_max_fixed::<u64>()
                        .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
                } else {
                    self.compute_min_max_fixed::<i64>()
                        .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
                };
            }
            FieldTypeTp::Duration | FieldTypeTp::Year => {
                return self
                    .compute_min_max_fixed::<i64>()
                    .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()));
            }
            FieldTypeTp::Timestamp
            | FieldTypeTp::DateTime
            | FieldTypeTp::Date
            | FieldTypeTp::NewDate
            | FieldTypeTp::Bit
            | FieldTypeTp::Enum => {
                return self
                    .compute_min_max_fixed::<u64>()
                    .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()));
            }
            FieldTypeTp::VarChar => {}
            FieldTypeTp::Json => {}
            FieldTypeTp::NewDecimal => {}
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
        return Some((min_val.unwrap(), max_val.unwrap()));
    }

    // index part:
    // num_packs(4) | pack_offsets | num_old_packs(4) | old_pack_offsets |
    // col_info_len(4) | col_info |
    // min_max_idx_len(4) | min_max_idx
    pub(crate) fn compute_size(&self) -> DataSizeTuple {
        let packs_data_size = self.compressed_packs.iter().map(|buf| buf.len()).sum();
        let old_packs_data_size = self.compressed_old_packs.iter().map(|buf| buf.len()).sum();
        let index_size = self.col_meta.compute_size();
        DataSizeTuple {
            packs_data_size,
            old_packs_data_size,
            index_size,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use test_util::init_log_for_test;
    use tidb_query_datatype::Collation::Utf8Mb4GeneralCi;

    use super::*;
    use crate::table::{
        columnar::{columnar::ColumnarFile, reader::ColumnarTableReader},
        sstable::InMemFile,
    };

    fn new_column_info(col_id: i64) -> ColumnInfo {
        let mut col_info = ColumnInfo::new();
        col_info.set_column_id(col_id);
        col_info
    }

    fn new_schema(table_id: i64) -> Schema {
        let mut schema = Schema::default();
        schema.table_id = table_id;
        schema.handle_column = new_int_handle_column_info();
        schema.version_column = new_version_column_info();
        let mut col_1 = new_column_info(1);
        col_1.set_tp(FieldTypeTp::LongLong as i32);
        let mut col_2 = new_column_info(2);
        col_2.set_tp(FieldTypeTp::VarChar as i32);
        col_2.set_collation(Utf8Mb4GeneralCi as i32);
        schema.columns.push(col_1);
        schema.columns.push(col_2);
        schema
    }

    #[test]
    fn test_columnar_builder() {
        init_log_for_test();
        let schema = new_schema(1);
        let mut table_builder = ColumnarTableBuilder::new(schema.clone(), 8, true);
        let mut block = Block::new(&table_builder.schema);
        let append_row = |block: &mut Block, i: i32, version: u64| {
            block.handles.push_value(&(i as i64).to_le_bytes());
            block.versions.push_value(&version.to_le_bytes());
            if i % 3 != 0 {
                block.columns[0].push_value(&(i as i64).to_le_bytes());
                block.columns[1].push_value(format!("abc_{}", i).as_bytes());
            } else {
                block.columns[0].push_null();
                block.columns[1].push_null();
            }
        };
        for i in 1..=10 {
            append_row(&mut block, i, 100);
            if i % 2 == 0 {
                append_row(&mut block, i, 90);
            }
            if i % 4 == 0 {
                append_row(&mut block, i, 80);
            }
        }
        table_builder.add_block(&block);
        for i in 11..=20 {
            append_row(&mut block, i, 100);
            if i % 2 == 0 {
                append_row(&mut block, i, 90);
            }
            if i % 4 == 0 {
                append_row(&mut block, i, 80);
            }
        }
        table_builder.add_block(&block);
        let mut file_builder = ColumnarFileBuilder::new(101);
        file_builder.add_table(table_builder);
        let file_data = file_builder.build();
        assert_eq!(file_data.capacity(), file_data.len());

        let mem_file = Arc::new(InMemFile::new(1, file_data.into()));
        let columnar_file = ColumnarFile::open(mem_file).unwrap();
        let mut reader = ColumnarTableReader::new(columnar_file, 1, schema.columns.clone());
        reader.rewind().unwrap();
        let mut block = Block::new(&schema);
        reader.read(&mut block, 100).unwrap();
        assert_eq!(block.handles.length(), 20);
    }
}
