// Copyright 2024 PingCAP, Inc.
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

use std::cmp::max;

use bytes::{Buf, BufMut};
use cloud_encryption::EncryptionKey;
use tidb_query_datatype::{
    Collation, FieldTypeFlag, FieldTypeTp,
    codec::table::{encode_common_handle_row_key, encode_row_key},
};
use tipb::ColumnInfo;

use crate::table::{
    ChecksumType, Error, LZ4_COMPRESSION, Result, SnapVersion, add_property,
    columnar::columnar::{
        Block, COLUMNAR_MAGIC, ColumnBuffer, ColumnMeta, ColumnarFileFooter, HANDLE_COL_ID,
        PACK_HAS_DELETE, PACK_HAS_MULTI_VERSION, PROP_KEY_PACK_MVCC_STATS, PackMvccStats,
        VERSION_COL_ID, compress_pack, get_unsigned,
    },
    compression::lz4_compress_bound_checked,
    format::checked_u32_sum,
    schema_file::Schema,
    sstable::PROP_KEY_ENCRYPTION_VER,
};

pub const PACK_MAX_ROW_COUNT: usize = 8192;
pub const PACK_FORMAT: u16 = 1;
pub const ENCODING_TYPE_NONE: u16 = 0;
pub const MAX_COLUMNAR_LEVEL: usize = 2;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static COLUMNAR_FILE_SIZE_LIMIT: usize;
}

// Unlike the rollover target, this limit cannot be exceeded even by one handle.
fn checked_columnar_size(parts: &[usize]) -> Result<usize> {
    let size = checked_u32_sum(parts)?;
    #[cfg(test)]
    if COLUMNAR_FILE_SIZE_LIMIT
        .try_with(|&limit| size > limit)
        .unwrap_or(false)
    {
        return Err(Error::FormatLimitExceeded);
    }
    Ok(size)
}

pub const PROP_KEY_SMALLEST: &[u8] = b"smallest";
pub const PROP_KEY_BIGGEST: &[u8] = b"biggest";
pub const PROP_KEY_MAX_VERSION: &[u8] = b"max_ver";
pub(crate) const PROP_KEY_ROW_COUNTS: &[u8] = b"row_counts";
pub const PROP_KEY_SNAP_VERSION: &[u8] = b"snap_ver";
pub const PROP_KEY_ESTIMATED_KV_SIZE: &[u8] = b"estimated_kv_size";
/// Original physical file ID used as the high half of encrypted pack IVs.
pub const PROP_KEY_ORIGIN_FID: &[u8] = b"origin_fid";

pub fn new_version_column_info() -> ColumnInfo {
    let mut col_info = ColumnInfo::new();
    col_info.set_column_id(VERSION_COL_ID as i64);
    col_info.set_tp(FieldTypeTp::LongLong as i32);
    let flag = FieldTypeFlag::UNSIGNED.bits();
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
    pub file_id: u64,
    snap_version: Option<SnapVersion>,
    tables: Vec<ColumnarTableBuilder>,
    estimated_size: usize,
    pub(crate) estimated_kv_size: usize,
    pub(crate) smallest: Vec<u8>,
    pub(crate) biggest: Vec<u8>,
    encryption_key: Option<EncryptionKey>,
}

#[derive(Debug)]
pub(crate) struct TableOffsets {
    pub(crate) table_ids: Vec<i64>,
    pub(crate) packs_offsets: Vec<u32>,
    pub(crate) index_offsets: Vec<u32>,
}

impl TableOffsets {
    fn new() -> Self {
        Self {
            table_ids: vec![],
            packs_offsets: vec![0],
            index_offsets: vec![0],
        }
    }

    fn push(&mut self, table_id: i64, packs_end_offset: u32, index_end_offset: u32) {
        self.table_ids.push(table_id);
        self.packs_offsets.push(packs_end_offset);
        self.index_offsets.push(index_end_offset);
    }

    pub(crate) fn parse(mut buf: &[u8], num_tables: u32) -> crate::table::Result<Self> {
        if buf.len() != Self::compute_size(num_tables as usize) {
            return Err(crate::table::Error::InvalidFileSize);
        }
        let mut table_offsets = TableOffsets::new();
        for _ in 0..num_tables {
            let table_id = buf.get_i64_le();
            let packs_offset = buf.get_u32_le();
            let index_offset = buf.get_u32_le();
            table_offsets.push(table_id, packs_offset, index_offset);
        }
        if !table_offsets.packs_offsets.is_sorted() || !table_offsets.index_offsets.is_sorted() {
            return Err(crate::table::Error::InvalidFileSize);
        }
        Ok(table_offsets)
    }

    pub(crate) fn compute_size(num_tables: usize) -> usize {
        num_tables * 16
    }

    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        for i in 0..self.table_ids.len() {
            buf.put_i64_le(self.table_ids[i]);
            buf.put_u32_le(self.packs_offsets[i + 1]);
            buf.put_u32_le(self.index_offsets[i + 1]);
        }
    }

    pub(crate) fn pack_range(&self, i: usize) -> std::ops::Range<u32> {
        self.packs_offsets[i]..self.packs_offsets[i + 1]
    }

    pub(crate) fn get_index_range(&self, i: usize) -> (u32, u32) {
        (self.index_offsets[i], self.index_offsets[i + 1])
    }

    pub(crate) fn index_offset(&self) -> u32 {
        *self.packs_offsets.last().unwrap()
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ColumnarTableBuildOptions {
    pub compression_type: u8,
    pub checksum_type: u8,
    pub max_columnar_table_size: usize,
    pub pack_max_row_count: usize,
    pub pack_max_size: usize,
}

impl Default for ColumnarTableBuildOptions {
    fn default() -> Self {
        Self {
            compression_type: LZ4_COMPRESSION,
            checksum_type: ChecksumType::Crc32.value(),
            max_columnar_table_size: 32 * 1024 * 1024,
            pack_max_row_count: 8192,
            pack_max_size: 256 * 1024,
        }
    }
}

#[allow(dead_code)]
impl ColumnarFileBuilder {
    pub fn new(
        file_id: u64,
        snap_version: Option<SnapVersion>,
        encryption_key: Option<EncryptionKey>,
    ) -> Self {
        ColumnarFileBuilder {
            file_id,
            snap_version,
            estimated_size: 0,
            estimated_kv_size: 0,
            tables: vec![],
            smallest: vec![],
            biggest: vec![],
            encryption_key,
        }
    }

    /// Flush buffered columns and account for all completed tables in this
    /// file.
    pub fn add_table(&mut self, mut table: ColumnarTableBuilder) -> Result<()> {
        // Finish the pack to get the data in buffer.
        table.finish_pack()?;
        self.estimated_size = self.size_with_table(&table)?;
        self.estimated_kv_size += table.get_estimated_kv_size();
        self.tables.push(table);
        Ok(())
    }

    pub(crate) fn size_with_table(&self, table: &ColumnarTableBuilder) -> Result<usize> {
        checked_columnar_size(&[self.estimated_size, table.get_estimated_size()])
    }

    /// Encode the file and return its checked metadata offset.
    pub fn build(&mut self) -> Result<(Vec<u8>, u32)> {
        if self.tables.is_empty() {
            return Ok((vec![], 0));
        }
        self.tables
            .sort_by(|a, b| a.schema.table_id.cmp(&b.schema.table_id));

        let mut max_version = 0;
        let mut rows = 0u64;
        let mut reclaimable = 0u64;
        let mut packs_total_size = 0;
        let mut index_total_size = 0;
        let mut tables_offsets = TableOffsets::new();
        for table in &mut self.tables {
            table.finish_table()?;
            max_version = max_version.max(table.max_version);
            rows += u64::from(table.row_count());
            reclaimable += table.pack_mvcc_stats_builder.reclaimable;
            let table_size = table.compute_size();
            packs_total_size =
                checked_columnar_size(&[packs_total_size, table_size.packs_data_size])?;
            index_total_size = checked_columnar_size(&[index_total_size, table_size.index_size])?;
            tables_offsets.push(
                table.schema.table_id,
                packs_total_size as u32,
                index_total_size as u32,
            );
        }
        let mut property_buf = vec![];
        let (smallest, biggest) = self.build_smallest_biggest();
        self.smallest = smallest;
        self.biggest = biggest;
        add_property(&mut property_buf, PROP_KEY_SMALLEST, &self.smallest);
        add_property(&mut property_buf, PROP_KEY_BIGGEST, &self.biggest);
        let mut counts = [0; 16];
        counts[..8].copy_from_slice(&rows.to_le_bytes());
        counts[8..].copy_from_slice(&reclaimable.to_le_bytes());
        add_property(&mut property_buf, PROP_KEY_ROW_COUNTS, &counts);
        add_property(
            &mut property_buf,
            PROP_KEY_MAX_VERSION,
            &max_version.to_le_bytes(),
        );
        add_property(
            &mut property_buf,
            PROP_KEY_ORIGIN_FID,
            &self.file_id.to_le_bytes(),
        );
        if let Some(snap_version) = self.snap_version {
            add_property(
                &mut property_buf,
                PROP_KEY_SNAP_VERSION,
                &snap_version.into_inner().to_le_bytes(),
            );
        }
        if let Some(encryption_key) = &self.encryption_key {
            add_property(
                &mut property_buf,
                PROP_KEY_ENCRYPTION_VER,
                &encryption_key.encryption_header().to_le_bytes(),
            );
        }
        add_property(
            &mut property_buf,
            PROP_KEY_ESTIMATED_KV_SIZE,
            &self.estimated_kv_size.to_le_bytes(),
        );
        // Validate the complete layout before allocating the output. This also
        // bounds every column base, encryption offset and index section length.
        let file_total_size = checked_columnar_size(&[
            packs_total_size,
            index_total_size,
            property_buf.len(),
            TableOffsets::compute_size(self.tables.len()),
            ColumnarFileFooter::compute_size(),
        ])?;
        let mut file_buffer = Vec::with_capacity(file_total_size);
        for tbl in &mut self.tables {
            tbl.build_packs(&mut file_buffer)?;
        }
        for tbl in &mut self.tables {
            tbl.build_index(&mut file_buffer);
        }
        file_buffer.extend_from_slice(&property_buf);
        tables_offsets.write_to(&mut file_buffer);
        let footer = ColumnarFileFooter {
            number_tables: self.tables.len() as u32,
            properties_size: property_buf.len() as u32,
            compression_type: LZ4_COMPRESSION,
            checksum_type: ChecksumType::Crc32.value(),
            format_version: 1,
            magic: COLUMNAR_MAGIC,
        };
        footer.write_to(&mut file_buffer);
        debug_assert_eq!(file_buffer.capacity(), file_buffer.len());
        Ok((file_buffer, tables_offsets.index_offset()))
    }

    fn build_smallest_biggest(&self) -> (Vec<u8>, Vec<u8>) {
        let first_table = self.tables.first().unwrap();
        let smallest_table_id = first_table.schema.table_id;
        let smallest_is_int_handle = first_table.handle_builder.col_meta.fixed_size > 0;
        let mut smallest_handle = first_table.handle_builder.handle_index[0].as_slice();
        let smallest_key = if smallest_is_int_handle {
            let smallest_int_handle = smallest_handle.get_i64_le();
            encode_row_key(smallest_table_id, smallest_int_handle)
        } else {
            encode_common_handle_row_key(smallest_table_id, smallest_handle)
        };
        let last_table = self.tables.last().unwrap();
        let biggest_table_id = last_table.schema.table_id;
        let biggest_is_int_handle = last_table.handle_builder.col_meta.fixed_size > 0;
        let mut biggest_handle = last_table.handle_builder.max_handle.as_slice();
        let biggest_key = if biggest_is_int_handle {
            let biggest_int_handle = biggest_handle.get_i64_le();
            encode_row_key(biggest_table_id, biggest_int_handle)
        } else {
            encode_common_handle_row_key(biggest_table_id, biggest_handle)
        };
        (smallest_key, biggest_key)
    }

    pub(crate) fn num_tables(&self) -> usize {
        self.tables.len()
    }

    pub(crate) fn get_snap_version(&self) -> Option<SnapVersion> {
        self.snap_version
    }

    pub(crate) fn reset(&mut self, id: u64) {
        self.file_id = id;
        self.estimated_size = 0;
        self.estimated_kv_size = 0;
        self.tables.clear();
    }
}

pub struct ColumnarTableBuilder {
    schema: Schema,
    handle_builder: ColumnarColumnBuilder,
    version_builder: ColumnarColumnBuilder,
    column_builders: Vec<ColumnarColumnBuilder>,
    compressed_handle_index: Vec<u8>,
    properties: Vec<u8>,
    max_version: u64,
    encryption_key: Option<EncryptionKey>,
    file_id: u64, // Used for encryption
    need_min_max: bool,
    del_marks: Vec<u8>,
    pack_mvcc_stats_builder: PackMvccStatsBuilder,
}

struct PackMvccStatsBuilder {
    reclaimable: u64,
    flags: Vec<u8>,
    current_flags: u8,
    last_handle: Vec<u8>,
    current_rows: usize,
}

impl PackMvccStatsBuilder {
    fn new() -> Self {
        Self {
            reclaimable: 0,
            flags: vec![],
            current_flags: 0,
            last_handle: vec![],
            current_rows: 0,
        }
    }

    fn append(&mut self, block: &Block, start_offset: usize, end_offset: usize) {
        for row_idx in start_offset..end_offset {
            let handle = block.handles.get_not_null_value(row_idx);
            let same_handle = self.current_rows > 0 && self.last_handle == handle;
            let is_delete = block.versions.is_null(row_idx);
            if same_handle {
                self.current_flags |= PACK_HAS_MULTI_VERSION;
            }
            if is_delete {
                self.current_flags |= PACK_HAS_DELETE;
            }
            if same_handle || is_delete {
                self.reclaimable += 1;
            }
            self.last_handle.clear();
            self.last_handle.extend_from_slice(handle);
            self.current_rows += 1;
        }
    }

    fn finish_pack(&mut self) {
        if self.current_rows == 0 {
            return;
        }
        self.flags.push(self.current_flags);
        self.current_flags = 0;
        self.last_handle.clear();
        self.current_rows = 0;
    }

    fn build(&self) -> PackMvccStats {
        PackMvccStats::new(self.flags.clone())
    }
}

#[allow(dead_code)]
impl ColumnarTableBuilder {
    pub fn new(
        schema: Schema,
        opts: ColumnarTableBuildOptions,
        encryption_key: Option<EncryptionKey>,
        file_id: u64,
        level: u32,
    ) -> Self {
        let pack_max_row_count = opts.pack_max_row_count;
        let pack_max_size = opts.pack_max_size;
        // Build min_max for the bottom level only.
        let need_min_max = level == MAX_COLUMNAR_LEVEL as u32;
        let mut column_builders = vec![];
        for col_info in &schema.columns {
            let col_builder = ColumnarColumnBuilder::new(
                col_info.clone(),
                pack_max_row_count,
                pack_max_size,
                need_min_max,
            );
            column_builders.push(col_builder);
        }
        let handle_col_info = schema.handle_column.clone();
        let handle_builder =
            ColumnarColumnBuilder::new(handle_col_info, pack_max_row_count, pack_max_size, false);
        let version_builder = ColumnarColumnBuilder::new(
            new_version_column_info(),
            pack_max_row_count,
            pack_max_size,
            need_min_max,
        );
        Self {
            schema,
            handle_builder,
            version_builder,
            column_builders,
            compressed_handle_index: vec![],
            properties: vec![],
            max_version: 0,
            encryption_key,
            file_id,
            need_min_max,
            del_marks: vec![],
            pack_mvcc_stats_builder: PackMvccStatsBuilder::new(),
        }
    }

    /// Make the current handle pack the last one in this table. Even after
    /// filtering leaves a short block, `append_handle` must stop at the first
    /// different handle so the caller can start a new file there.
    pub(crate) fn finish_at_next_handle(&mut self) {
        let rows = self.handle_builder.pack_buffer.length();
        debug_assert!(rows > 0);
        self.handle_builder.pack_max_row_count = rows;
    }

    pub(crate) fn append_block(&mut self, block: &Block, start_offset: usize) -> Result<usize> {
        let (end_offset, finish_pack) =
            self.handle_builder
                .append_handle(&block.handles, start_offset, block.length())?;
        self.pack_mvcc_stats_builder
            .append(block, start_offset, end_offset);
        if finish_pack {
            self.pack_mvcc_stats_builder.finish_pack();
        }
        if self.need_min_max {
            block
                .versions
                .append_nulls_to(&mut self.del_marks, start_offset, end_offset);
        }
        self.version_builder.append(
            &block.versions,
            Some(&self.del_marks),
            finish_pack,
            start_offset,
            end_offset,
        )?;
        for (i, col_buf) in block.columns.iter().enumerate() {
            let col_builder = &mut self.column_builders[i];
            col_builder.append(
                col_buf,
                Some(&self.del_marks),
                finish_pack,
                start_offset,
                end_offset,
            )?;
        }
        for i in start_offset..end_offset {
            self.max_version = max(self.max_version, block.versions.get_version(i))
        }
        Ok(end_offset)
    }

    fn finish_pack(&mut self) -> Result<()> {
        self.handle_builder.finish_pack(None)?;
        self.pack_mvcc_stats_builder.finish_pack();
        self.version_builder.finish_pack(Some(&self.del_marks))?;
        for col_builder in &mut self.column_builders {
            col_builder.finish_pack(Some(&self.del_marks))?;
        }
        Ok(())
    }

    fn finish_table(&mut self) -> Result<()> {
        // add_table has already flushed the data packs.
        // handle index add the handle next to the max handle
        // to avoid out of range seek load the last pack.
        if self.handle_builder.col_meta.fixed_size > 0 {
            let next_handle = self.handle_builder.max_handle.as_slice().get_i64_le();
            // if the handle is already i64::MAX, there is no next handle.
            if next_handle != i64::MAX {
                self.handle_builder
                    .handle_index
                    .push((next_handle + 1).to_le_bytes().to_vec());
            }
        } else {
            let mut next_handle = self.handle_builder.max_handle.clone();
            next_handle.push(0);
            self.handle_builder.handle_index.push(next_handle);
        };
        self.compressed_handle_index = self.handle_builder.build_handle_index()?;
        self.version_builder.finish_min_max_pack()?;
        for col_builder in &mut self.column_builders {
            col_builder.finish_min_max_pack()?;
        }
        add_property(
            &mut self.properties,
            PROP_KEY_MAX_VERSION,
            &self.max_version.to_le_bytes(),
        );
        let pack_mvcc_stats = self.pack_mvcc_stats_builder.build();
        add_property(
            &mut self.properties,
            PROP_KEY_PACK_MVCC_STATS,
            &pack_mvcc_stats.encode(),
        );
        Ok(())
    }

    pub(crate) fn compute_size(&self) -> DataSizeTuple {
        let mut total_size = DataSizeTuple::default();
        if self.handle_builder.row_count == 0 {
            return total_size;
        }
        let handle_col_size = self.handle_builder.compute_size();
        total_size.add(handle_col_size);
        let version_col_size = self.version_builder.compute_size();
        total_size.add(version_col_size);
        for col_builder in &self.column_builders {
            let col_size = col_builder.compute_size();
            total_size.add(col_size);
        }
        total_size.index_size += 4 + self.compressed_handle_index.len();
        // num columns(4) | table properties size(4) |
        total_size.index_size += 8;
        total_size.index_size += self.properties.len();
        total_size
    }

    fn build_packs(&mut self, output_buf: &mut Vec<u8>) -> Result<()> {
        for column in std::iter::once(&mut self.handle_builder)
            .chain(std::iter::once(&mut self.version_builder))
            .chain(&mut self.column_builders)
        {
            column
                .col_meta
                .pack_offsets
                .update_base(output_buf.len() as u32)?;
            for pack in &column.compressed_packs {
                if let Some(encryption_key) = &self.encryption_key {
                    encryption_key.encrypt(pack, self.file_id, output_buf.len() as u32, output_buf);
                } else {
                    output_buf.extend_from_slice(pack);
                }
            }
        }
        Ok(())
    }

    pub(crate) fn build_index(&mut self, output_buf: &mut Vec<u8>) {
        let num_columns = self.column_builders.len() as u32 + 3;
        output_buf.put_u32_le(num_columns);
        self.handle_builder.col_meta.write_to(output_buf);
        self.version_builder.col_meta.write_to(output_buf);
        for column in &mut self.column_builders {
            column.col_meta.write_to(output_buf);
        }
        output_buf.put_u32_le(self.compressed_handle_index.len() as u32);
        output_buf.extend_from_slice(&self.compressed_handle_index);
        output_buf.put_u32_le(self.properties.len() as u32);
        output_buf.extend_from_slice(&self.properties);
    }

    fn get_estimated_size(&self) -> usize {
        let mut estimated_size =
            self.handle_builder.estimated_size + self.version_builder.estimated_size;
        for cb in &self.column_builders {
            estimated_size += cb.estimated_size;
        }
        estimated_size
    }

    pub(crate) fn get_estimated_kv_size(&self) -> usize {
        let mut estimated_kv_size =
            self.handle_builder.estimated_kv_size + self.version_builder.estimated_kv_size;
        for cb in &self.column_builders {
            estimated_kv_size += cb.get_estimated_kv_size();
        }
        estimated_kv_size
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.handle_builder.row_count == 0
    }

    pub(crate) fn row_count(&self) -> u32 {
        self.handle_builder.row_count
    }
}

pub struct ColumnarColumnBuilder {
    col_meta: ColumnMeta,
    pack_buffer: ColumnBuffer,
    pack_max_row_count: usize,
    pack_max_size: usize,
    row_count: u32,
    is_handle: bool,
    handle_index: Vec<Vec<u8>>,
    max_handle: Vec<u8>,
    uncompressed_buf: Vec<u8>,
    compressed_buf: Vec<u8>,
    compressed_packs: Vec<Vec<u8>>,
    estimated_size: usize,
    estimated_kv_size: usize,
}

#[derive(Default, Copy, Clone, Debug)]
pub(crate) struct DataSizeTuple {
    packs_data_size: usize,
    index_size: usize,
}

impl DataSizeTuple {
    pub fn add(&mut self, other: Self) {
        self.packs_data_size += other.packs_data_size;
        self.index_size += other.index_size;
    }
}

impl ColumnarColumnBuilder {
    pub(crate) fn new(
        col_info: ColumnInfo,
        pack_max_row_count: usize,
        pack_max_size: usize,
        need_min_max: bool,
    ) -> Self {
        let col_id = col_info.get_column_id() as i32;
        let col_meta = ColumnMeta::new(col_info, need_min_max);
        let buffer = ColumnBuffer::new(col_id, col_meta.fixed_size, col_meta.nullable);
        let is_handle = col_id == HANDLE_COL_ID || col_meta.col_info.get_pk_handle();
        Self {
            col_meta,
            pack_buffer: buffer,
            pack_max_row_count,
            pack_max_size,
            row_count: 0,
            is_handle,
            handle_index: vec![],
            max_handle: vec![],
            uncompressed_buf: vec![],
            compressed_buf: vec![],
            compressed_packs: vec![],
            estimated_size: 0,
            estimated_kv_size: 0,
        }
    }

    pub(crate) fn append(
        &mut self,
        input: &ColumnBuffer,
        del_marks: Option<&[u8]>,
        finish_pack: bool,
        row_offset: usize,
        row_end_off: usize,
    ) -> Result<()> {
        // Ensure the fixed-size column has same pack index with handle column to use
        // filter
        if self.is_fixed() {
            self.append_fixed(input, del_marks, finish_pack, row_offset, row_end_off)
        } else {
            self.append_var(input, del_marks, row_offset, row_end_off)
        }
    }

    fn append_fixed(
        &mut self,
        input: &ColumnBuffer,
        del_marks: Option<&[u8]>,
        finish_pack: bool,
        row_offset: usize,
        row_end_off: usize,
    ) -> Result<()> {
        self.pack_buffer.append(input, row_offset, row_end_off);
        // The handle column has already checked the cumulative row count.
        self.row_count += (row_end_off - row_offset) as u32;
        if finish_pack {
            self.finish_pack(del_marks)?;
        }
        Ok(())
    }

    fn append_var(
        &mut self,
        input: &ColumnBuffer,
        del_marks: Option<&[u8]>,
        row_offset: usize,
        row_end_off: usize,
    ) -> Result<()> {
        let mut current_offset = row_offset;
        while current_offset < row_end_off {
            let pack_remain = self.pack_max_row_count - self.pack_buffer.length();
            let end_idx_in_length_limit = current_offset + pack_remain;
            let pack_size_remain = self.pack_max_size - self.pack_buffer.data_size();
            let end_idx_in_size_limit =
                input.get_end_idx_in_size_limit(current_offset, pack_size_remain);
            let limited_end_offset = std::cmp::min(end_idx_in_length_limit, end_idx_in_size_limit);
            let current_end_offset = std::cmp::min(row_end_off, limited_end_offset);
            // The row crossing the soft pack size limit is included. Its byte
            // offset must still fit when appended to the current buffer.
            checked_u32_sum(&[
                self.pack_buffer.data_size(),
                input.variable_data_size(current_offset, current_end_offset),
            ])?;
            self.pack_buffer
                .append(input, current_offset, current_end_offset);
            self.row_count += (current_end_offset - current_offset) as u32;
            if self.pack_buffer.length() >= self.pack_max_row_count
                || self.pack_buffer.data_size() >= self.pack_max_size
            {
                self.finish_pack(del_marks)?;
            }
            current_offset = current_end_offset;
        }
        Ok(())
    }

    pub(crate) fn append_handle(
        &mut self,
        input: &ColumnBuffer,
        row_offset: usize,
        row_end_off: usize,
    ) -> Result<(usize, bool /* finish pack */)> {
        debug_assert!(self.is_handle);
        for i in row_offset..row_end_off {
            let handle = input.get_not_null_value(i);
            let current_length = self.pack_buffer.length();
            if current_length >= self.pack_max_row_count {
                let last_handle = self.pack_buffer.get_not_null_value(current_length - 1);
                if last_handle != handle {
                    self.finish_pack(None)?;
                    return Ok((i, true));
                }
            }
            self.row_count = self
                .row_count
                .checked_add(1)
                .ok_or(Error::FormatLimitExceeded)?;
            if !self.is_fixed() {
                checked_u32_sum(&[self.pack_buffer.data_size(), handle.len()])?;
            }
            self.pack_buffer.push_value(handle);
        }
        Ok((row_end_off, false))
    }

    fn finish_pack(&mut self, del_marks: Option<&[u8]>) -> Result<()> {
        let current_length = self.pack_buffer.length();
        if current_length == 0 {
            return Ok(());
        }
        if self.is_handle {
            let pack_first_handle = self.pack_buffer.get_not_null_value(0).to_vec();
            self.handle_index.push(pack_first_handle);
            let last_handle = self.pack_buffer.get_not_null_value(current_length - 1);
            self.max_handle.truncate(0);
            self.max_handle.extend_from_slice(last_handle);
        }
        self.fill_uncompressed_buf()?;
        let (total_len, offset) = self.col_meta.pack_offsets.end_offset();
        if let Some(mut min_max) = self.col_meta.min_max.take() {
            let del_marks = &del_marks.unwrap()[offset as usize..self.row_count as usize];
            // If there is any null value and not deleted, we should set has_null to true.
            let has_null = self.pack_buffer.nullable
                && (0..current_length).any(|i| self.pack_buffer.is_null(i) && del_marks[i] == 0);
            min_max.push_has_null(has_null);
            if let Some((min, max)) = self.compute_min_max(del_marks) {
                min_max.push_value(&min);
                min_max.push_value(&max);
                min_max.push_has_value(true);
            } else {
                min_max.push_null();
                min_max.push_null();
                min_max.push_has_value(false);
            }
            self.col_meta.min_max = Some(min_max);
        }
        let pack = self.compress_pack()?;
        let end = checked_columnar_size(&[total_len as usize, pack.len()])?;
        self.col_meta.pack_offsets.push(end as u32, self.row_count);
        self.estimated_size = end;
        self.compressed_packs.push(pack);
        self.pack_buffer.reset();
        Ok(())
    }

    fn build_handle_index(&mut self) -> Result<Vec<u8>> {
        debug_assert!(self.is_handle);
        for handle_val in &self.handle_index {
            checked_u32_sum(&[self.pack_buffer.data_size(), handle_val.len()])?;
            self.pack_buffer.push_value(handle_val);
        }
        self.fill_uncompressed_buf()?;
        self.compress_pack()
    }

    fn fill_uncompressed_buf(&mut self) -> Result<()> {
        // A handle can keep a pack open across many blocks. Check the expanded
        // size before materializing constant values or copying a large buffer.
        let rows = self.pack_buffer.length();
        let offsets = if self.is_fixed() { 0 } else { (rows + 1) * 4 };
        let nulls = if self.pack_buffer.nullable { rows } else { 0 };
        let size = 8 + offsets + self.pack_buffer.data_size() + nulls;
        lz4_compress_bound_checked(size)?;
        self.pack_buffer.write_to(&mut self.uncompressed_buf);
        debug_assert_eq!(self.uncompressed_buf.len(), size);
        Ok(())
    }

    fn compress_pack(&mut self) -> Result<Vec<u8>> {
        self.estimated_kv_size += self.uncompressed_buf.len();
        compress_pack(&self.uncompressed_buf, &mut self.compressed_buf)
    }

    fn finish_min_max_pack(&mut self) -> Result<()> {
        if let Some(min_max) = self.col_meta.min_max.take() {
            min_max.write_to(&mut self.uncompressed_buf);
            let compressed_buf = self.compress_pack()?;
            self.col_meta.compressed_min_max_pack = compressed_buf;
        }
        Ok(())
    }

    fn compute_min_max(&self, del_marks: &[u8]) -> Option<(Vec<u8>, Vec<u8>)> {
        let tp = FieldTypeTp::from_i32(self.col_meta.col_info.get_tp()).unwrap();
        let is_unsigned = get_unsigned(&self.col_meta.col_info);
        debug_assert!(self.pack_buffer.length() > 0);
        match tp {
            FieldTypeTp::Unspecified => {}
            FieldTypeTp::Float | FieldTypeTp::Double => {
                return self
                    .compute_min_max_fixed::<f64>(del_marks)
                    .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()));
            }
            FieldTypeTp::Null => {}
            FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::LongLong => {
                return if is_unsigned {
                    self.compute_min_max_fixed::<u64>(del_marks)
                        .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
                } else {
                    self.compute_min_max_fixed::<i64>(del_marks)
                        .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()))
                };
            }
            FieldTypeTp::Duration | FieldTypeTp::Year => {
                return self
                    .compute_min_max_fixed::<i64>(del_marks)
                    .map(|(min, max)| (min.to_le_bytes().to_vec(), max.to_le_bytes().to_vec()));
            }
            FieldTypeTp::Timestamp
            | FieldTypeTp::DateTime
            | FieldTypeTp::Date
            | FieldTypeTp::NewDate
            | FieldTypeTp::Bit
            | FieldTypeTp::Enum => {
                return self
                    .compute_min_max_fixed::<u64>(del_marks)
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

    fn compute_min_max_fixed<T: bytemuck::AnyBitPattern + PartialOrd>(
        &self,
        del_marks: &[u8],
    ) -> Option<(T, T)> {
        let mut min_val = None;
        let mut max_val = None;
        for i in 0..self.pack_buffer.length() {
            let is_deleted = del_marks[i] == 1;
            let is_null = self.pack_buffer.nullable && self.pack_buffer.is_null(i);
            // Skip the deleted or null value.
            if is_deleted || is_null {
                continue;
            }
            let val = bytemuck::pod_read_unaligned::<T>(self.pack_buffer.get_not_null_value(i));
            if min_val.is_none() {
                min_val = Some(val);
                max_val = Some(val);
                continue;
            }
            if min_val.unwrap() > val {
                min_val = Some(val);
            }
            if max_val.unwrap() < val {
                max_val = Some(val);
            }
        }
        let min_val = min_val?;
        let max_val = max_val?;
        Some((min_val, max_val))
    }

    // index part:
    // num_packs(4) | pack_offsets | num_old_packs(4) | old_pack_offsets |
    // col_info_len(4) | col_info |
    // min_max_idx_len(4) | min_max_idx
    pub(crate) fn compute_size(&self) -> DataSizeTuple {
        let packs_data_size = self.compressed_packs.iter().map(|buf| buf.len()).sum();
        let index_size = self.col_meta.compute_size();
        DataSizeTuple {
            packs_data_size,
            index_size,
        }
    }

    pub(crate) fn get_estimated_kv_size(&self) -> usize {
        self.estimated_kv_size
    }

    #[inline]
    fn is_fixed(&self) -> bool {
        self.col_meta.fixed_size > 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_columnar_pack_rejects_oversized_constant_before_expansion() {
        let mut column = ColumnarColumnBuilder::new(new_version_column_info(), 2, 32, false);
        column
            .pack_buffer
            .append_const_value(&[0; 8], false, 1 << 28);
        assert!(matches!(
            column.finish_pack(None),
            Err(Error::Lz4CompressBoundFailed { .. })
        ));
        assert!(column.uncompressed_buf.is_empty());
    }

    #[test]
    fn test_columnar_pack_end_at_u32_limit() {
        // Seed the previous end offset instead of allocating a 4 GiB column.
        let finish = |start| {
            let mut column =
                ColumnarColumnBuilder::new(new_common_handle_column_info(), 2, 32, false);
            column.col_meta.pack_offsets.push(start, 0);
            column.pack_buffer.push_value(b"handle");
            column.row_count = 1;
            column.finish_pack(None)?;
            Ok(column.col_meta.pack_offsets.end_offset().0)
        };
        let pack_len = finish(0).unwrap();
        let exact = u32::MAX - pack_len;
        assert_eq!(finish(exact).unwrap(), u32::MAX);
        assert!(matches!(finish(exact + 1), Err(Error::FormatLimitExceeded)));
    }
}
