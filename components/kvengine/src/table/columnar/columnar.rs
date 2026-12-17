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

use std::{convert::TryInto, ops::Range, sync::Arc};

use aligned_vec::{AVec, avec};
use bytes::{Buf, BufMut};
use collections::HashMap;
use kvenginepb::ColumnarCreate;
use protobuf::Message;
use tidb_query_datatype::{
    FieldTypeAccessor, FieldTypeFlag, FieldTypeTp, codec::table::EXTRA_COMMIT_TS_COL_ID,
};
use tipb::ColumnInfo;

use crate::{
    metrics::{ENGINE_COLUMNAR_FILE_CACHE_HIT, ENGINE_COLUMNAR_FILE_CACHE_MISS},
    table::{
        BoundedDataSet, DataBound, Error, InnerKey, LZ4_COMPRESSION, SnapVersion,
        columnar::{
            ColumnarFileCache, PROP_KEY_ESTIMATED_KV_SIZE,
            builder::{
                ENCODING_TYPE_NONE, PACK_FORMAT, PROP_KEY_BIGGEST, PROP_KEY_MAX_VERSION,
                PROP_KEY_ORIGIN_FID, PROP_KEY_SMALLEST, PROP_KEY_SNAP_VERSION, TableOffsets,
            },
            columnar_meta_cache::ColumnarMetaCache,
        },
        file::File,
        schema_file::Schema,
        search,
        sstable::{
            L0Table, PROP_KEY_ENCRYPTION_VER, parse_prop_data, parse_u32_property,
            parse_u64_property,
        },
    },
};

pub const HANDLE_COL_ID: i32 = -1;
pub(crate) const VERSION_COL_ID: i32 = -1024;
pub(crate) const PROP_KEY_PACK_MVCC_STATS: &[u8] = b"pack_mvcc_stats_v1";
pub const PROP_KEY_MVCC_STATS: &[u8] = b"mvcc_stats_v1";
pub(crate) const PACK_HAS_DELETE: u8 = 1 << 0;
pub(crate) const PACK_HAS_MULTI_VERSION: u8 = 1 << 1;
const PACK_MVCC_STATS_VERSION: u8 = 1;
const COLUMNAR_MVCC_STATS_VERSION: u8 = 1;
const COLUMNAR_MVCC_STATS_ENCODED_LEN: usize = 1 + 8 * 3;

/// Exact per-file MVCC row counters computed during columnar file build.
///
/// Within each table rows are sorted by `(handle ASC, version DESC)`:
/// - `total_rows`: total physical rows in the file across all tables.
/// - `old_version_rows`: rows whose handle equals the preceding row's handle
///   within the same table (all non-latest MVCC versions, including old
///   deletes).
/// - `latest_delete_rows`: latest-version rows for a handle whose version is a
///   delete tombstone.
///
/// `old_version_rows` and `latest_delete_rows` are strictly disjoint subsets of
/// `total_rows`, so `old_version_rows + latest_delete_rows <= total_rows`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ColumnarMvccStats {
    pub total_rows: u64,
    pub old_version_rows: u64,
    pub latest_delete_rows: u64,
}

impl ColumnarMvccStats {
    pub fn reclaimable_rows(&self) -> u64 {
        self.old_version_rows
            .saturating_add(self.latest_delete_rows)
    }

    pub fn reclaimable_ratio(&self) -> Option<f64> {
        (self.total_rows > 0).then(|| self.reclaimable_rows() as f64 / self.total_rows as f64)
    }

    pub(crate) fn add(&mut self, other: Self) {
        self.total_rows = self.total_rows.saturating_add(other.total_rows);
        self.old_version_rows = self.old_version_rows.saturating_add(other.old_version_rows);
        self.latest_delete_rows = self
            .latest_delete_rows
            .saturating_add(other.latest_delete_rows);
    }

    pub(crate) fn encode(&self) -> [u8; COLUMNAR_MVCC_STATS_ENCODED_LEN] {
        let mut buf = [0u8; COLUMNAR_MVCC_STATS_ENCODED_LEN];
        buf[0] = COLUMNAR_MVCC_STATS_VERSION;
        buf[1..9].copy_from_slice(&self.total_rows.to_le_bytes());
        buf[9..17].copy_from_slice(&self.old_version_rows.to_le_bytes());
        buf[17..25].copy_from_slice(&self.latest_delete_rows.to_le_bytes());
        buf
    }

    pub(crate) fn parse(mut buf: &[u8]) -> Option<Self> {
        if buf.len() != COLUMNAR_MVCC_STATS_ENCODED_LEN {
            return None;
        }
        let version = buf.get_u8();
        if version != COLUMNAR_MVCC_STATS_VERSION {
            return None;
        }
        let total_rows = buf.get_u64_le();
        let old_version_rows = buf.get_u64_le();
        let latest_delete_rows = buf.get_u64_le();
        if old_version_rows.saturating_add(latest_delete_rows) > total_rows {
            return None;
        }
        Some(Self {
            total_rows,
            old_version_rows,
            latest_delete_rows,
        })
    }
}

/// Recognizes version read requests without changing the persisted column ID.
pub fn is_version_column(col_id: i64) -> bool {
    col_id == VERSION_COL_ID as i64 || col_id == EXTRA_COMMIT_TS_COL_ID
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ColumnBufferKind {
    Materialized,
    Const { len: usize, is_null: bool },
}

pub const COLUMNAR_MAGIC: u32 = 0xc01e32ae;

#[derive(Default, Clone, Debug, PartialEq)]
pub struct VectorIndexDef {
    pub index_id: i64,
    pub col_id: i64,
    pub dimension: usize,
    pub index_kind: String,
    pub specs: HashMap<String, Vec<u8>>,
}

impl VectorIndexDef {
    pub fn to_pb(&self) -> kvenginepb::VectorIndexDef {
        let mut vec_idx_pb = kvenginepb::VectorIndexDef::new();
        vec_idx_pb.set_index_id(self.index_id);
        vec_idx_pb.set_col_id(self.col_id);
        vec_idx_pb.set_index_kind(self.index_kind.clone());
        for (k, v) in &self.specs {
            vec_idx_pb.mut_spec_keys().push(k.clone());
            vec_idx_pb.mut_spec_values().push(v.clone());
        }
        vec_idx_pb
    }

    pub fn from_pb(dimension: usize, vec_idx_pb: &kvenginepb::VectorIndexDef) -> Self {
        let mut specs = HashMap::default();
        for i in 0..vec_idx_pb.spec_keys.len() {
            let key = vec_idx_pb.spec_keys[i].clone();
            let val = vec_idx_pb.spec_values[i].clone();
            specs.insert(key, val);
        }
        Self {
            index_id: vec_idx_pb.index_id,
            col_id: vec_idx_pb.col_id,
            dimension,
            index_kind: vec_idx_pb.index_kind.clone(),
            specs,
        }
    }
}

#[repr(C)]
pub struct ColumnarFileFooter {
    pub number_tables: u32,
    pub properties_size: u32,
    pub compression_type: u8,
    pub checksum_type: u8,
    pub format_version: u16,
    pub magic: u32,
}

fn take_bytes<'a>(buf: &mut &'a [u8], len: usize) -> crate::table::Result<&'a [u8]> {
    buf.split_off(..len).ok_or(Error::InvalidFileSize)
}

fn take_section<'a>(buf: &mut &'a [u8]) -> crate::table::Result<&'a [u8]> {
    let len = buf.try_get_u32_le().map_err(|_| Error::InvalidFileSize)?;
    take_bytes(buf, len as usize)
}

impl ColumnarFileFooter {
    pub fn parse(mut buf: &[u8]) -> crate::table::Result<Self> {
        if buf.len() != Self::compute_size() {
            return Err(Error::InvalidFileSize);
        }
        let number_tables = buf.get_u32_le();
        let properties_size = buf.get_u32_le();
        let compression_type = buf.get_u8();
        let checksum_type = buf.get_u8();
        let format_version = buf.get_u16_le();
        let magic = buf.get_u32_le();
        if magic != COLUMNAR_MAGIC {
            return Err(Error::InvalidMagicNumber);
        }
        if format_version != 1 {
            return Err(Error::Other(format!(
                "unknown columnar file format {format_version}"
            )));
        }
        Ok(Self {
            number_tables,
            properties_size,
            compression_type,
            checksum_type,
            format_version,
            magic,
        })
    }

    pub fn write_to(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(self.number_tables);
        buf.put_u32_le(self.properties_size);
        buf.put_u8(self.compression_type);
        buf.put_u8(self.checksum_type);
        buf.put_u16_le(self.format_version);
        buf.put_u32_le(self.magic);
    }

    pub const fn compute_size() -> usize {
        4 + 4 + 1 + 1 + 2 + 4
    }
}

pub(crate) struct HandleIndex {
    pub(crate) buf: ColumnBuffer,
}

impl HandleIndex {
    fn new(buf: ColumnBuffer) -> Self {
        Self { buf }
    }

    pub(crate) fn search_pack_idx(&self, mut handle: &[u8]) -> usize {
        let idx = if handle.is_empty() {
            0
        } else if self.buf.fixed_size > 0 {
            let int_handle = handle.get_i64_le();
            search(self.buf.length(), |i| {
                self.buf.get_int_handle_value(i) > int_handle
            })
        } else {
            search(self.buf.length(), |i| {
                self.buf.get_not_null_value(i) > handle
            })
        };
        if idx == 0 { 0 } else { idx - 1 }
    }
}

pub(crate) struct TableMeta {
    pub(crate) table_id: i64,
    pub(crate) size: u64,
    pub(crate) handle_index: HandleIndex,
    pub(crate) handle_column: Arc<ColumnMeta>,
    pub(crate) version_column: Arc<ColumnMeta>,
    pub(crate) columns: HashMap<i32, Arc<ColumnMeta>>,
    pub(crate) max_version: Option<u64>,
    pub(crate) pack_mvcc_stats: Option<PackMvccStats>,
}

impl TableMeta {
    pub(crate) fn parse(
        table_id: i64,
        pack_range: Range<u32>,
        mut buf: &[u8],
    ) -> crate::table::Result<Self> {
        let mut size = buf.len();
        let num_cols = buf.try_get_u32_le().map_err(|_| Error::InvalidFileSize)?;
        if num_cols < 3 {
            return Err(Error::InvalidFileSize);
        }
        // The writer appends the columns in metadata order, without gaps.
        let mut next_pack = pack_range.start;
        let mut read_column = || -> crate::table::Result<ColumnMeta> {
            let (column, rest) = ColumnMeta::parse(buf)?;
            if column.pack_offsets.get(0).0 != next_pack {
                return Err(Error::InvalidFileSize);
            }
            next_pack = column.pack_offsets.end_offset().0;
            buf = rest;
            Ok(column)
        };
        let handle_column = read_column()?;
        let version_column = read_column()?;
        if version_column.pack_offsets.row_offsets != handle_column.pack_offsets.row_offsets {
            return Err(Error::InvalidFileSize);
        }
        let mut columns = HashMap::default();
        for _ in 0..(num_cols - 3) {
            let col = read_column()?;
            // Rough filters address fixed-width packs by the handle pack index.
            // Variable-width columns split by byte size and share only the row total.
            let aligned = if col.fixed_size == 0 {
                col.rows() == handle_column.rows()
            } else {
                col.pack_offsets.row_offsets == handle_column.pack_offsets.row_offsets
            };
            if !aligned {
                return Err(Error::InvalidFileSize);
            }
            columns.insert(col.col_info.get_column_id() as i32, Arc::new(col));
        }
        if next_pack != pack_range.end {
            return Err(Error::InvalidFileSize);
        }
        let mut uncompressed_buf = avec![];
        let compressed_handle_idx_buf = take_section(&mut buf)?;
        let handle_col_id = handle_column.col_info.get_column_id() as i32;
        let mut handle_index_buf = ColumnBuffer::new(
            handle_col_id,
            handle_column.fixed_size,
            handle_column.nullable,
        );
        decompress_pack(compressed_handle_idx_buf, &mut uncompressed_buf)?;
        // refine the size
        let column_meta_mem_size = std::mem::size_of::<ColumnMeta>();
        let self_mem_size = std::mem::size_of::<TableMeta>();
        size += column_meta_mem_size * num_cols as usize;
        size += self_mem_size;
        size += uncompressed_buf.len();
        size -= compressed_handle_idx_buf.len();
        let trailing = handle_index_buf.parse(&uncompressed_buf, None)?;
        let packs = handle_column.pack_offsets.num_packs();
        if !trailing.is_empty()
            || packs == 0
            || !(packs..=packs + 1).contains(&handle_index_buf.length())
        {
            return Err(Error::InvalidFileSize);
        }
        let handle_index = HandleIndex::new(handle_index_buf);
        let properties = take_section(&mut buf)?;
        let mut prop_remain = properties;
        let mut max_version = None;
        let mut pack_mvcc_stats = None;
        while !prop_remain.is_empty() {
            let (key, val, remain) = parse_prop_data(prop_remain)?;
            if key == PROP_KEY_MAX_VERSION {
                max_version = Some(parse_u64_property(val)?);
            } else if key == PROP_KEY_PACK_MVCC_STATS {
                pack_mvcc_stats = PackMvccStats::parse(val, handle_column.pack_offsets.num_packs());
            }
            prop_remain = remain;
        }
        Ok(Self {
            table_id,
            size: size as u64,
            handle_index,
            handle_column: Arc::new(handle_column),
            version_column: Arc::new(version_column),
            columns,
            max_version,
            pack_mvcc_stats,
        })
    }

    pub fn get_last_handle(&self) -> &[u8] {
        self.handle_index
            .buf
            .get_not_null_value(self.handle_index.buf.length() - 1)
    }

    pub(crate) fn pack_row_range(&self, pack_idx: usize) -> (usize, usize) {
        let (_, row_start) = self.handle_column.pack_offsets.get(pack_idx);
        let (_, row_end) = self.handle_column.pack_offsets.get(pack_idx + 1);
        (row_start as usize, row_end as usize)
    }

    pub(crate) fn is_pack_clean_for_read(&self, pack_idx: usize) -> bool {
        self.pack_mvcc_stats
            .as_ref()
            .map(|stats| stats.is_clean(pack_idx))
            .unwrap_or(false)
    }

    pub(crate) fn has_pack_mvcc_stats(&self) -> bool {
        self.pack_mvcc_stats.is_some()
    }
}

#[derive(Clone, Debug, PartialEq)]
pub(crate) struct PackMvccStats {
    flags: Vec<u8>,
}

impl PackMvccStats {
    pub(crate) fn new(flags: Vec<u8>) -> Self {
        Self { flags }
    }

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(1 + 4 + self.flags.len());
        buf.put_u8(PACK_MVCC_STATS_VERSION);
        buf.put_u32_le(self.flags.len() as u32);
        buf.extend_from_slice(&self.flags);
        buf
    }

    pub(crate) fn parse(mut buf: &[u8], expected_num_packs: usize) -> Option<Self> {
        if buf.len() < 5 {
            return None;
        }
        let version = buf.get_u8();
        if version != PACK_MVCC_STATS_VERSION {
            return None;
        }
        let num_packs = buf.get_u32_le() as usize;
        if num_packs != expected_num_packs || buf.len() != num_packs {
            return None;
        }
        Some(Self {
            flags: buf.to_vec(),
        })
    }

    #[cfg(test)]
    pub(crate) fn flags(&self) -> &[u8] {
        &self.flags
    }

    pub(crate) fn is_clean(&self, pack_idx: usize) -> bool {
        self.flags
            .get(pack_idx)
            .map(|flag| flag & (PACK_HAS_DELETE | PACK_HAS_MULTI_VERSION) == 0)
            .unwrap_or(false)
    }
}

pub struct MinMaxIndex {
    pub(crate) min_max: ColumnBuffer,
    pub(crate) has_null_marks: Vec<u8>,
    pub(crate) has_value_marks: Vec<u8>,
}

impl MinMaxIndex {
    pub(crate) fn new(col_id: i32, fixed_size: usize, nullable: bool) -> Self {
        let min_max = ColumnBuffer::new(col_id, fixed_size, nullable);
        Self {
            min_max,
            has_null_marks: vec![],
            has_value_marks: vec![],
        }
    }

    pub(crate) fn push_value(&mut self, data: &[u8]) {
        self.min_max.push_value(data);
    }

    pub(crate) fn push_null(&mut self) {
        self.min_max.push_null();
    }

    pub(crate) fn push_has_null(&mut self, has_null: bool) {
        self.has_null_marks.push(has_null as u8);
    }

    pub(crate) fn push_has_value(&mut self, has_value: bool) {
        self.has_value_marks.push(has_value as u8);
    }

    pub(crate) fn has_null_marks(&self, pack_idx: usize) -> bool {
        self.has_null_marks[pack_idx] == 1
    }

    pub(crate) fn has_value_marks(&self, pack_idx: usize) -> bool {
        self.has_value_marks[pack_idx] == 1
    }

    pub(crate) fn parse(&mut self, mut buf: &[u8]) -> crate::table::Result<()> {
        self.min_max.reset();
        buf = self.min_max.parse(buf, None)?;
        let length = self.min_max.length() / 2;
        if !self.min_max.length().is_multiple_of(2) || buf.len() < length * 2 {
            return Err(Error::InvalidFileSize);
        }
        let (legacy_nulls, marks) = buf.split_at(buf.len() - length * 2);
        let (has_null, has_value) = marks.split_at(length);
        // Legacy push_null wrote 1 even for NOT NULL columns, adding two 1s per
        // pack without bounds before the trailing mark arrays.
        if !legacy_nulls.is_empty() {
            let missing_bounds = has_value.iter().filter(|&&m| m == 0).count() * 2;
            if self.min_max.nullable
                || legacy_nulls.len() != missing_bounds
                || legacy_nulls.iter().any(|&m| m != 1)
            {
                return Err(Error::InvalidFileSize);
            }
        }
        self.has_null_marks.clear();
        self.has_null_marks.extend_from_slice(has_null);
        self.has_value_marks.clear();
        self.has_value_marks.extend_from_slice(has_value);
        Ok(())
    }

    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        buf.clear();
        self.min_max.append_to(buf);
        buf.extend_from_slice(&self.has_null_marks);
        buf.extend_from_slice(&self.has_value_marks);
    }

    pub(crate) fn check_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);
        // value >= min && value <= max
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
            && field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    pub(crate) fn check_not_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        if self.has_null_marks(pack_idx) {
            return true;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);
        // value != min || value != max
        field_cmp(value, min, field_type, is_unsigned) != std::cmp::Ordering::Equal
            || field_cmp(value, max, field_type, is_unsigned) != std::cmp::Ordering::Equal
    }

    pub(crate) fn check_less(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        // value > min
        field_cmp(value, min, field_type, is_unsigned) == std::cmp::Ordering::Greater
    }

    pub(crate) fn check_less_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        // value >= min
        field_cmp(value, min, field_type, is_unsigned) >= std::cmp::Ordering::Equal
    }

    pub(crate) fn check_greater(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);
        // value < max
        field_cmp(value, max, field_type, is_unsigned) == std::cmp::Ordering::Less
    }

    pub(crate) fn check_greater_equal(
        &self,
        pack_idx: usize,
        value: &[u8],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);
        // value <= max
        field_cmp(value, max, field_type, is_unsigned) <= std::cmp::Ordering::Equal
    }

    pub(crate) fn check_in(
        &self,
        pack_idx: usize,
        values: &[Vec<u8>],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        for value in values {
            if self.check_equal(pack_idx, value, field_type, is_unsigned) {
                return true;
            }
        }
        false
    }

    pub(crate) fn check_not_in(
        &self,
        pack_idx: usize,
        values: &[Vec<u8>],
        field_type: FieldTypeTp,
        is_unsigned: bool,
    ) -> bool {
        if !self.has_value_marks(pack_idx) {
            return false;
        }
        if self.has_null_marks(pack_idx) {
            return true;
        }
        let min = self.min_max.get_not_null_value(pack_idx * 2);
        let max = self.min_max.get_not_null_value(pack_idx * 2 + 1);

        // Special case: if min and max are equal, and that value is in the list,
        // then the pack only contains that one value.
        if field_cmp(min, max, field_type, is_unsigned) == std::cmp::Ordering::Equal {
            for value in values {
                if field_cmp(min, value, field_type, is_unsigned) == std::cmp::Ordering::Equal {
                    return false;
                }
            }
        }

        // For the general case, we can't be sure if the pack contains only values from
        // the list without scanning or having more detailed statistics, so we
        // return true to be safe.
        true
    }

    pub(crate) fn check_is_null(&self, pack_idx: usize) -> bool {
        self.has_null_marks(pack_idx)
    }
}

fn field_cmp(
    mut a: &[u8],
    mut b: &[u8],
    field_type: FieldTypeTp,
    is_unsigned: bool,
) -> std::cmp::Ordering {
    match field_type {
        FieldTypeTp::Unspecified => {
            panic!("field type is unspecified");
        }
        FieldTypeTp::Float | FieldTypeTp::Double => {
            let a = a.get_f64_le();
            let b = b.get_f64_le();
            a.partial_cmp(&b).unwrap()
        }
        FieldTypeTp::Null => std::cmp::Ordering::Equal,
        FieldTypeTp::Tiny
        | FieldTypeTp::Short
        | FieldTypeTp::Int24
        | FieldTypeTp::Long
        | FieldTypeTp::LongLong => {
            if is_unsigned {
                let a = a.get_u64_le();
                let b = b.get_u64_le();
                a.cmp(&b)
            } else {
                let a = a.get_i64_le();
                let b = b.get_i64_le();
                a.cmp(&b)
            }
        }
        FieldTypeTp::Duration | FieldTypeTp::Year => {
            let a = a.get_i64_le();
            let b = b.get_i64_le();
            a.cmp(&b)
        }
        FieldTypeTp::Timestamp
        | FieldTypeTp::DateTime
        | FieldTypeTp::Date
        | FieldTypeTp::NewDate
        | FieldTypeTp::Bit
        | FieldTypeTp::Enum => {
            let a = a.get_u64_le();
            let b = b.get_u64_le();
            a.cmp(&b)
        }
        _ => {
            unimplemented!("field type is not supported");
        }
    }
}

pub struct ColumnMeta {
    pub(crate) col_info: ColumnInfo,
    pub(crate) fixed_size: usize,
    pub(crate) nullable: bool,
    // The length is number_of_packs + 1, the last element is the end offset of the last pack.
    pub(crate) pack_offsets: PackOffsets,
    // table level min-max, contains just two values, can be used to filter the whole file.
    pub(crate) min_max: Option<MinMaxIndex>,
    pub(crate) compressed_min_max_pack: Vec<u8>,
}

impl ColumnMeta {
    pub(crate) fn new(col_info: ColumnInfo, need_min_max: bool) -> Self {
        let col_id = col_info.get_column_id() as i32;
        let fixed_size = get_fixed_size(&col_info);
        let nullable = get_nullable(&col_info);
        let min_max = (can_build_min_max(&col_info) && need_min_max)
            .then(|| MinMaxIndex::new(col_id, fixed_size, nullable));
        Self {
            col_info,
            fixed_size,
            nullable,
            pack_offsets: PackOffsets::default(),
            min_max,
            compressed_min_max_pack: vec![],
        }
    }

    pub(crate) fn parse(mut buf: &[u8]) -> crate::table::Result<(Self, &[u8])> {
        let pack_offsets = PackOffsets::parse(buf).ok_or(Error::InvalidFileSize)?;
        buf = &buf[pack_offsets.compute_size()..];
        let col_info_buf = take_section(&mut buf)?;
        let mut col_info = ColumnInfo::new();
        col_info
            .merge_from_bytes(col_info_buf)
            .map_err(|e| Error::Other(e.to_string()))?;
        FieldTypeTp::from_i32(col_info.get_tp())
            .ok_or_else(|| Error::Other(format!("unknown column type {}", col_info.get_tp())))?;
        let col_id = col_info.get_column_id() as i32;
        let fixed_size = get_fixed_size(&col_info);
        let nullable = get_nullable(&col_info);
        let compressed_min_max_idx_buf = take_section(&mut buf)?;
        let min_max_opt = if !compressed_min_max_idx_buf.is_empty() {
            let mut uncompressed_min_max_buf = avec![];
            decompress_pack(compressed_min_max_idx_buf, &mut uncompressed_min_max_buf)?;
            let mut min_max = MinMaxIndex::new(col_id, fixed_size, nullable);
            min_max.parse(&uncompressed_min_max_buf)?;
            if min_max.has_value_marks.len() != pack_offsets.num_packs() {
                return Err(Error::InvalidFileSize);
            }
            Some(min_max)
        } else {
            None
        };
        take_section(&mut buf)?; // Reserved column properties.
        Ok((
            Self {
                col_info,
                fixed_size,
                nullable,
                pack_offsets,
                min_max: min_max_opt,
                compressed_min_max_pack: vec![],
            },
            buf,
        ))
    }

    // num_packs(4) | pack_offsets | num_old_packs(4) | old_pack_offsets |
    // col_info_len(4) | col_info |
    // min_max_idx_len(4) | min_max_idx | column_props_len(4) | column_props
    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        self.pack_offsets.write_to(buf);
        let col_info_len = self.col_info.compute_size();
        buf.put_u32_le(col_info_len);
        let col_info_bin = self.col_info.write_to_bytes().unwrap();
        buf.extend_from_slice(&col_info_bin);
        buf.put_u32_le(self.compressed_min_max_pack.len() as u32);
        buf.extend_from_slice(&self.compressed_min_max_pack);
        buf.put_u32_le(0);
    }

    pub(crate) fn compute_size(&self) -> usize {
        let pack_offsets_len = 4 + self.pack_offsets.offsets.len() * 8;
        let col_info_len = 4 + self.col_info.compute_size() as usize;
        let min_max_idx_len = 4 + self.compressed_min_max_pack.len();
        let column_props_len = 4;
        pack_offsets_len + col_info_len + min_max_idx_len + column_props_len
    }

    pub(crate) fn get_pack_offset(&self, pack_idx: usize) -> ((u32, u32), (u32, u32)) {
        if pack_idx >= self.pack_offsets.num_packs() {
            info!(
                "get pack offset idx {} off {:?} row {:?}",
                pack_idx, self.pack_offsets.offsets, self.pack_offsets.row_offsets
            );
        }
        let start = self.pack_offsets.get(pack_idx);
        let end = self.pack_offsets.get(pack_idx + 1);
        (start, end)
    }

    pub(crate) fn rows(&self) -> usize {
        let (_, row_count) = self.pack_offsets.end_offset();
        row_count as usize
    }
}

pub struct PackOffsets {
    offsets: Vec<u32>,
    row_offsets: Vec<u32>,
}

impl Default for PackOffsets {
    fn default() -> Self {
        Self {
            offsets: vec![0],
            row_offsets: vec![0],
        }
    }
}

impl PackOffsets {
    pub fn parse(mut buf: &[u8]) -> Option<Self> {
        let offsets_len = buf.try_get_u32_le().ok()? as usize;
        if offsets_len == 0 || offsets_len > buf.len() / 8 {
            return None;
        }
        let mut offsets = Vec::with_capacity(offsets_len);
        let mut row_offsets = Vec::with_capacity(offsets_len);
        for _ in 0..offsets_len {
            offsets.push(buf.get_u32_le());
        }
        for _ in 0..offsets_len {
            row_offsets.push(buf.get_u32_le());
        }
        if !offsets.is_sorted() || !row_offsets.is_sorted() || row_offsets[0] != 0 {
            return None;
        }
        Some(Self {
            offsets,
            row_offsets,
        })
    }

    pub fn compute_size(&self) -> usize {
        4 + self.offsets.len() * 8
    }

    pub fn write_to(&self, buf: &mut Vec<u8>) {
        buf.put_u32_le(self.offsets.len() as u32);
        buf.extend_from_slice(bytemuck::cast_slice(&self.offsets));
        buf.extend_from_slice(bytemuck::cast_slice(&self.row_offsets));
    }

    pub fn push(&mut self, offset: u32, row_offset: u32) {
        self.offsets.push(offset);
        self.row_offsets.push(row_offset);
    }

    pub fn get(&self, idx: usize) -> (u32, u32) {
        (self.offsets[idx], self.row_offsets[idx])
    }

    pub fn end_offset(&self) -> (u32, u32) {
        let idx = self.offsets.len() - 1;
        (self.offsets[idx], self.row_offsets[idx])
    }

    pub fn update_base(&mut self, base: u32) {
        for offset in &mut self.offsets {
            *offset += base;
        }
    }

    pub fn num_packs(&self) -> usize {
        self.offsets.len() - 1
    }

    pub fn search_pack_idx(&self, from_pack_idx: usize, row_idx: u32) -> usize {
        for (i, &row_off) in self.row_offsets[from_pack_idx..].iter().enumerate() {
            if row_idx < row_off {
                return from_pack_idx + i - 1;
            }
        }
        self.num_packs()
    }

    /// Finds the pack containing an absolute physical row.
    ///
    /// This intentionally does not use the cursor-oriented `search_pack_idx`:
    /// late materialization resolves rows independently for every column.
    pub fn find_pack_idx(&self, row_idx: u32) -> Option<usize> {
        let num_packs = self.num_packs();
        if num_packs == 0 || row_idx >= self.row_offsets[num_packs] {
            return None;
        }

        let upper_bound = self
            .row_offsets
            .partition_point(|&offset| offset <= row_idx);
        Some(upper_bound - 1)
    }
}

#[derive(Clone)]
pub struct ColumnarFile {
    core: Arc<ColumnarFileCore>,
}

impl ColumnarFile {
    pub fn open(
        file: Arc<dyn File>,
        cache: Option<ColumnarFileCache>,
        columnar_meta_cache: ColumnarMetaCache,
    ) -> crate::table::Result<Self> {
        if let Some(ref cache) = cache {
            if let Some(columnar_file) = cache.get(&file.id()) {
                ENGINE_COLUMNAR_FILE_CACHE_HIT.inc();
                return Ok(columnar_file);
            }
            ENGINE_COLUMNAR_FILE_CACHE_MISS.inc();
        }

        let file_len = file.size();
        let footer_len = ColumnarFileFooter::compute_size();
        let footer_offset = file_len
            .checked_sub(footer_len as u64)
            .ok_or(Error::InvalidFileSize)?;
        let footer_data = file.read_footer(footer_len)?;
        let footer = ColumnarFileFooter::parse(&footer_data)?;

        let table_offsets_size = TableOffsets::compute_size(footer.number_tables as usize) as u64;
        let table_offsets_offset = footer_offset
            .checked_sub(table_offsets_size)
            .ok_or(Error::InvalidFileSize)?;
        let buf = file.read_table_meta(table_offsets_offset, table_offsets_size as usize)?;
        let table_offsets = TableOffsets::parse(&buf, footer.number_tables)?;
        let mut smallest_key = vec![];
        let mut biggest_key = vec![];
        let mut max_version = 0;
        let mut snap_version = None;
        let mut encryption_ver = 0;
        let mut origin_fid = None;
        let mut estimated_kv_size = 0;
        let mut mvcc_stats = None;
        let property_offset = table_offsets_offset
            .checked_sub(footer.properties_size as u64)
            .ok_or(Error::InvalidFileSize)?;
        let property_buf =
            file.read_table_meta(property_offset, footer.properties_size as usize)?;
        let mut prop_remain = property_buf.as_ref();
        while !prop_remain.is_empty() {
            let (key, val, remain) = parse_prop_data(prop_remain)?;
            if key == PROP_KEY_SMALLEST {
                smallest_key = val.to_vec();
            } else if key == PROP_KEY_BIGGEST {
                biggest_key = val.to_vec();
            } else if key == PROP_KEY_MAX_VERSION {
                max_version = parse_u64_property(val)?;
            } else if key == PROP_KEY_SNAP_VERSION {
                snap_version = Some(parse_u64_property(val)?.into());
            } else if key == PROP_KEY_ENCRYPTION_VER {
                encryption_ver = parse_u32_property(val)?;
            } else if key == PROP_KEY_ORIGIN_FID {
                origin_fid = Some(parse_u64_property(val)?);
            } else if key == PROP_KEY_ESTIMATED_KV_SIZE {
                estimated_kv_size = parse_u64_property(val)? as usize;
            } else if key == PROP_KEY_MVCC_STATS {
                mvcc_stats = ColumnarMvccStats::parse(val);
            }
            prop_remain = remain;
        }
        let mut tables = HashMap::default();
        let index_offset = table_offsets.index_offset();
        for i in 0..footer.number_tables as usize {
            let (idx_start, idx_end) = table_offsets.get_index_range(i);
            if u64::from(index_offset) + u64::from(idx_end) > property_offset {
                return Err(Error::InvalidFileSize);
            }
            let off = u64::from(index_offset) + u64::from(idx_start);
            let len = (idx_end - idx_start) as usize;
            tables.insert(
                table_offsets.table_ids[i],
                TableLocation {
                    meta_offset: off,
                    meta_len: len,
                    packs: table_offsets.pack_range(i),
                },
            );
        }

        let file_id = file.id();
        let columnar_file = Self {
            core: Arc::new(ColumnarFileCore {
                file,
                smallest_key,
                biggest_key,
                max_version,
                snap_version,
                tables,
                columnar_meta_cache,
                encryption_ver,
                origin_fid,
                index_offset,
                estimated_kv_size,
                mvcc_stats,
            }),
        };
        if let Some(ref cache) = cache {
            cache.insert(file_id, columnar_file.clone())
        }
        Ok(columnar_file)
    }

    #[cfg(test)]
    pub(crate) fn get_table(&self, table_id: i64) -> Arc<TableMeta> {
        self.try_get_table(table_id).unwrap()
    }

    pub(crate) fn try_get_table(&self, table_id: i64) -> crate::table::Result<Arc<TableMeta>> {
        self.core
            .columnar_meta_cache
            .try_get_with(self.id(), table_id, || {
                let location = self.core.tables.get(&table_id).ok_or(Error::NotFound)?;
                let buf = self
                    .core
                    .file
                    .read_table_meta(location.meta_offset, location.meta_len)?;
                let table_meta = TableMeta::parse(table_id, location.packs.clone(), &buf)?;
                Ok(Arc::new(table_meta))
            })
    }

    pub(crate) fn iter_tables(&self) -> impl Iterator<Item = &i64> {
        self.core.tables.keys()
    }

    pub(crate) fn has_table(&self, table_id: i64) -> bool {
        self.core.tables.contains_key(&table_id)
    }

    pub fn get_table_last_handle(&self, table_id: i64) -> crate::table::Result<Option<Vec<u8>>> {
        if !self.has_table(table_id) {
            return Ok(None);
        }
        let table_meta = self.try_get_table(table_id)?;
        Ok(Some(table_meta.get_last_handle().to_vec()))
    }

    pub fn get_file(&self) -> Arc<dyn File> {
        self.core.file.clone()
    }

    pub fn id(&self) -> u64 {
        self.core.file.id()
    }

    pub fn get_smallest(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.core.smallest_key)
    }

    pub fn get_biggest(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.core.biggest_key)
    }

    pub fn get_table_ids(&self) -> Vec<i64> {
        self.core.tables.keys().cloned().collect()
    }

    /// Build a minimal [`Schema`] for reading this columnar file.
    ///
    /// This schema only contains handle/version columns (and empty `columns`),
    /// which is sufficient for debugging handle/version/delete information.
    pub fn infer_table_schema(&self, table_id: i64) -> crate::table::Result<Schema> {
        use schema::schema::StorageClassSpec;

        use crate::table::schema_file::SchemaBuf;

        let table_meta = self.try_get_table(table_id)?;
        let handle_column: ColumnInfo = table_meta.handle_column.col_info.clone();
        let version_column: ColumnInfo = table_meta.version_column.col_info.clone();
        let max_col_id = handle_column
            .get_column_id()
            .max(version_column.get_column_id());
        let schema_buf = SchemaBuf::new(
            table_id,
            handle_column,
            version_column,
            vec![],
            vec![],
            max_col_id,
            vec![],
            vec![],
            StorageClassSpec::default(),
            None,
        );
        Ok(Schema::new(schema_buf))
    }

    /// The offset of first table meta (index).
    #[inline]
    pub fn get_meta_offset(&self) -> u32 {
        self.get_index_offset()
    }

    pub fn get_index_offset(&self) -> u32 {
        self.core.index_offset
    }

    pub fn has_data_in_range(&self, start_key: InnerKey<'_>, end_key: InnerKey<'_>) -> bool {
        self.get_smallest() < end_key && self.get_biggest() >= start_key
    }

    pub fn get_max_version(&self) -> u64 {
        self.core.max_version
    }

    pub fn mvcc_stats(&self) -> Option<ColumnarMvccStats> {
        self.core.mvcc_stats
    }

    pub fn get_snap_version(&self) -> Option<SnapVersion> {
        self.core.snap_version
    }

    pub fn size(&self) -> u64 {
        self.core.file.size()
    }

    pub fn mem_size(&self) -> u64 {
        // `mem_size` is meta file size for IA file.
        self.core.file.mem_size()
    }

    pub fn table_count(&self) -> usize {
        self.core.tables.len()
    }

    pub fn get_encryption_ver(&self) -> u32 {
        self.core.encryption_ver
    }

    /// Returns the file ID used to encrypt this file before any physical ID
    /// remap.
    pub fn get_origin_fid(&self) -> Option<u64> {
        self.core.origin_fid
    }

    pub(crate) fn encryption_fid(&self) -> u64 {
        self.core.origin_fid.unwrap_or_else(|| self.id())
    }

    pub fn get_estimated_kv_size(&self) -> usize {
        self.core.estimated_kv_size
    }

    /// Sum of handle column rows across all tables in this columnar file.
    pub fn estimated_rows(&self) -> crate::table::Result<usize> {
        self.core
            .tables
            .keys()
            .map(|id| {
                let table = self.try_get_table(*id)?;
                Ok(table.handle_column.rows())
            })
            .sum()
    }

    pub fn to_columnar_create(&self, lvl: usize) -> ColumnarCreate {
        let mut columnar_create = ColumnarCreate::new();
        columnar_create.set_id(self.id());
        columnar_create.set_level(lvl as u32);
        columnar_create.set_smallest(self.get_smallest().to_vec());
        columnar_create.set_biggest(self.get_biggest().to_vec());
        columnar_create.set_meta_offset(self.get_meta_offset());
        columnar_create
            .set_snap_version(self.get_snap_version().map(|v| v.into_inner()).unwrap_or(0));
        columnar_create
    }
}

impl BoundedDataSet for ColumnarFile {
    fn data_bound(&self) -> DataBound<'_> {
        DataBound::new(self.get_smallest(), self.get_biggest(), true)
    }
}

struct TableLocation {
    meta_offset: u64,
    meta_len: usize,
    packs: Range<u32>,
}

struct ColumnarFileCore {
    file: Arc<dyn File>,
    smallest_key: Vec<u8>,
    biggest_key: Vec<u8>,
    max_version: u64,
    snap_version: Option<SnapVersion>,
    tables: HashMap<i64, TableLocation>,
    columnar_meta_cache: ColumnarMetaCache,
    encryption_ver: u32,
    origin_fid: Option<u64>,
    index_offset: u32,
    estimated_kv_size: usize,
    mvcc_stats: Option<ColumnarMvccStats>,
}

#[derive(Clone)]
pub struct ColumnBuffer {
    pub(crate) col_id: i32,
    pub(crate) nullable: bool,
    pub(crate) fixed_size: usize,
    pub(crate) data_buf: Vec<u8>,
    pub(crate) offsets: Vec<u32>,
    pub(crate) nulls: Vec<u8>,
    kind: ColumnBufferKind,
}

impl ColumnBuffer {
    pub(crate) fn new(col_id: i32, fixed_size: usize, nullable: bool) -> Self {
        let offsets = if fixed_size > 0 { vec![] } else { vec![0] };
        Self {
            col_id,
            nullable,
            fixed_size,
            data_buf: vec![],
            offsets,
            nulls: vec![],
            kind: ColumnBufferKind::Materialized,
        }
    }

    pub(crate) fn new_from_col_info(col_info: &ColumnInfo) -> Self {
        let col_id = col_info.get_column_id() as i32;
        let fixed_size = get_fixed_size(col_info);
        // Virtual generated columns are not persisted in row data. The storage layer
        // should return NULL placeholders and let TiDB compute the actual
        // values.
        //
        // These columns may still carry the NOT_NULL flag, but we must treat them as
        // nullable here so we can encode NULLs in the columnar block.
        let nullable = get_nullable(col_info);
        Self::new(col_id, fixed_size, nullable)
    }

    fn const_state(&self) -> Option<(usize, bool)> {
        match self.kind {
            ColumnBufferKind::Materialized => None,
            ColumnBufferKind::Const { len, is_null } => Some((len, is_null)),
        }
    }

    fn set_const_value(&mut self, data: &[u8], is_null: bool, len: usize) {
        debug_assert!(len > 0);
        if self.fixed_size > 0 && !data.is_empty() {
            debug_assert_eq!(data.len(), self.fixed_size);
        }
        self.data_buf.truncate(0);
        if self.fixed_size > 0 || !is_null {
            self.data_buf.extend_from_slice(data);
        }
        if self.fixed_size == 0 {
            self.offsets.truncate(1);
            self.offsets[0] = 0;
        } else {
            self.offsets.truncate(0);
        }
        self.nulls.truncate(0);
        self.kind = ColumnBufferKind::Const { len, is_null };
    }

    fn append_const_data_bytes(
        target: &mut Vec<u8>,
        fixed_size: usize,
        data: &[u8],
        is_null: bool,
        rows: usize,
    ) {
        if rows == 0 {
            return;
        }
        if fixed_size > 0 {
            if !data.is_empty() {
                debug_assert_eq!(data.len(), fixed_size);
            }
            if data.iter().all(|byte| *byte == 0) {
                target.resize(target.len() + rows * fixed_size, 0);
            } else {
                target.reserve(rows * fixed_size);
                for _ in 0..rows {
                    target.extend_from_slice(data);
                }
            }
        } else if !is_null && !data.is_empty() {
            target.reserve(rows * data.len());
            for _ in 0..rows {
                target.extend_from_slice(data);
            }
        }
    }

    fn append_materialized_const_value(&mut self, data: &[u8], is_null: bool, rows: usize) {
        debug_assert!(matches!(self.kind, ColumnBufferKind::Materialized));
        Self::append_const_data_bytes(&mut self.data_buf, self.fixed_size, data, is_null, rows);
        if self.fixed_size == 0 {
            let step = if is_null { 0 } else { data.len() as u32 };
            let mut offset = self.offsets.last().copied().unwrap_or(0);
            self.offsets.reserve(rows);
            for _ in 0..rows {
                offset += step;
                self.offsets.push(offset);
            }
        }
        if self.nullable {
            self.nulls
                .resize(self.nulls.len() + rows, if is_null { 1 } else { 0 });
        }
    }

    fn ensure_materialized(&mut self) {
        let Some((len, is_null)) = self.const_state() else {
            return;
        };
        let data = self.data_buf.clone();
        self.kind = ColumnBufferKind::Materialized;
        if self.fixed_size == 0 {
            self.offsets.truncate(1);
            self.offsets[0] = 0;
        } else {
            self.offsets.truncate(0);
        }
        self.data_buf.truncate(0);
        self.nulls.truncate(0);
        self.append_materialized_const_value(&data, is_null, len);
    }

    fn row_is_null(&self, idx: usize) -> bool {
        match self.kind {
            ColumnBufferKind::Materialized => self.nullable && self.nulls[idx] == 1,
            ColumnBufferKind::Const { is_null, .. } => self.nullable && is_null,
        }
    }

    pub(crate) fn append_nulls_to(
        &self,
        target: &mut Vec<u8>,
        row_offset: usize,
        row_end_offset: usize,
    ) {
        if row_offset >= row_end_offset {
            return;
        }
        let len = row_end_offset - row_offset;
        match self.kind {
            ColumnBufferKind::Materialized => {
                if self.nullable {
                    target.extend_from_slice(&self.nulls[row_offset..row_end_offset]);
                } else {
                    target.resize(target.len() + len, 0);
                }
            }
            ColumnBufferKind::Const { is_null, .. } => {
                target.resize(
                    target.len() + len,
                    if self.nullable && is_null { 1 } else { 0 },
                );
            }
        }
    }

    pub(crate) fn set_null(&mut self, idx: usize, is_null: bool) {
        debug_assert!(!is_null || self.nullable);
        self.ensure_materialized();
        if self.nullable {
            self.nulls[idx] = is_null as u8;
        }
    }

    pub fn length(&self) -> usize {
        match self.kind {
            ColumnBufferKind::Materialized => self
                .data_buf
                .len()
                .checked_div(self.fixed_size)
                .unwrap_or_else(|| self.offsets.len() - 1),
            ColumnBufferKind::Const { len, .. } => len,
        }
    }

    pub fn data_size(&self) -> usize {
        match self.kind {
            ColumnBufferKind::Materialized => self.data_buf.len(),
            ColumnBufferKind::Const { len, is_null } => {
                if self.fixed_size > 0 {
                    self.fixed_size * len
                } else if is_null {
                    0
                } else {
                    self.data_buf.len() * len
                }
            }
        }
    }

    pub fn total_byte_size(&self) -> u64 {
        let offsets_size = if self.fixed_size == 0 {
            (self.offsets.len() * std::mem::size_of::<u32>()) as u64
        } else {
            0
        };
        self.data_buf.len() as u64 + offsets_size + self.nulls.len() as u64
    }

    // Used by proxy.
    pub fn col_id(&self) -> i32 {
        self.col_id
    }

    pub fn get_end_idx_in_size_limit(&self, from_idx: usize, size_limit: usize) -> usize {
        if self.fixed_size > 0 {
            return self.length();
        }
        match self.kind {
            ColumnBufferKind::Materialized => {
                let start = self.offsets[from_idx] as usize;
                let end = self.offsets.last().cloned().unwrap() as usize;
                if end - start > size_limit {
                    for (i, &offset) in self.offsets[from_idx + 1..].iter().enumerate() {
                        if offset as usize - start > size_limit {
                            return from_idx + 1 + i;
                        }
                    }
                }
                self.length()
            }
            ColumnBufferKind::Const { len, is_null } => {
                let value_len = if is_null { 0 } else { self.data_buf.len() };
                let Some(rows_fit) = size_limit.checked_div(value_len) else {
                    return len;
                };
                let rows_fit = std::cmp::max(1, rows_fit);
                std::cmp::min(len, from_idx + rows_fit)
            }
        }
    }

    pub(crate) fn reset(&mut self) {
        self.kind = ColumnBufferKind::Materialized;
        if self.fixed_size == 0 {
            self.offsets.truncate(1);
            self.offsets[0] = 0;
        } else {
            self.offsets.truncate(0);
        }
        self.data_buf.truncate(0);
        self.nulls.truncate(0);
    }

    pub(crate) fn push_null(&mut self) {
        self.ensure_materialized();
        self.push_zero();
        if self.nullable {
            self.nulls.push(1);
        }
    }

    pub(crate) fn push_zero(&mut self) {
        self.ensure_materialized();
        if self.fixed_size > 0 {
            self.data_buf
                .resize(self.data_buf.len() + self.fixed_size, 0);
        } else {
            self.offsets.push(self.data_buf.len() as u32);
        }
    }

    // version is not 0 and delete is true represents mvcc delete.
    // version < safe_ts when delete is true represents tombstone.
    #[allow(dead_code)]
    pub(crate) fn push_version(&mut self, version: u64, is_delete: bool) {
        debug_assert_eq!(self.col_id, VERSION_COL_ID);
        self.ensure_materialized();
        self.data_buf.put_u64_le(version);
        if self.nullable {
            self.nulls.push(is_delete as u8);
        }
    }

    pub(crate) fn push_value(&mut self, data: &[u8]) {
        self.ensure_materialized();
        self.data_buf.extend_from_slice(data);
        if self.fixed_size == 0 {
            self.offsets.push(self.data_buf.len() as u32);
        } else {
            debug_assert_eq!(data.len(), self.fixed_size);
        }
        if self.nullable {
            self.nulls.push(0);
        }
    }

    pub(crate) fn append_const_value(&mut self, data: &[u8], is_null: bool, rows: usize) {
        if rows == 0 {
            return;
        }

        debug_assert!(
            !is_null || self.nullable,
            "column {} is not nullable",
            self.col_id
        );
        if self.fixed_size > 0 && !is_null {
            debug_assert_eq!(data.len(), self.fixed_size);
        }
        if let Some((len, current_is_null)) = self.const_state() {
            if current_is_null == is_null && self.data_buf.as_slice() == data {
                self.kind = ColumnBufferKind::Const {
                    len: len + rows,
                    is_null,
                };
                return;
            }
            self.ensure_materialized();
            self.append_materialized_const_value(data, is_null, rows);
            return;
        }
        if self.length() == 0 {
            self.set_const_value(data, is_null, rows);
        } else {
            self.append_materialized_const_value(data, is_null, rows);
        }
    }

    #[inline]
    pub fn get_not_null_value(&self, idx: usize) -> &[u8] {
        debug_assert!(!self.row_is_null(idx), "id: {}, idx {}", self.col_id, idx);
        match self.kind {
            ColumnBufferKind::Const { is_null: false, .. } => &self.data_buf,
            ColumnBufferKind::Const { is_null: true, .. } => unreachable!(),
            ColumnBufferKind::Materialized => {
                if self.fixed_size == 0 {
                    let start = self.offsets[idx] as usize;
                    let end = self.offsets[idx + 1] as usize;
                    &self.data_buf[start..end]
                } else {
                    let start = idx * self.fixed_size;
                    let end = (idx + 1) * self.fixed_size;
                    &self.data_buf[start..end]
                }
            }
        }
    }

    pub fn mut_not_null_value(&mut self, idx: usize) -> &mut [u8] {
        self.ensure_materialized();
        debug_assert!(!self.row_is_null(idx), "id: {}, idx {}", self.col_id, idx);
        if self.fixed_size == 0 {
            let start = self.offsets[idx] as usize;
            let end = self.offsets[idx + 1] as usize;
            &mut self.data_buf[start..end]
        } else {
            let start = idx * self.fixed_size;
            let end = (idx + 1) * self.fixed_size;
            &mut self.data_buf[start..end]
        }
    }

    pub fn get_value(&self, idx: usize) -> Option<&[u8]> {
        if self.row_is_null(idx) {
            return None;
        }
        Some(self.get_not_null_value(idx))
    }

    fn get_raw_fixed_value(&self, idx: usize) -> &[u8] {
        debug_assert!(self.fixed_size > 0);
        match self.kind {
            ColumnBufferKind::Const { .. } => &self.data_buf,
            ColumnBufferKind::Materialized => {
                let start = idx * self.fixed_size;
                let end = (idx + 1) * self.fixed_size;
                &self.data_buf[start..end]
            }
        }
    }

    #[inline]
    pub fn get_int_handle_value(&self, idx: usize) -> i64 {
        debug_assert!(self.fixed_size == 8);
        self.get_raw_fixed_value(idx).get_i64_le()
    }

    pub fn get_version(&self, idx: usize) -> u64 {
        debug_assert!(self.col_id == VERSION_COL_ID);
        self.get_raw_fixed_value(idx).get_u64_le()
    }

    pub fn is_null(&self, idx: usize) -> bool {
        debug_assert!(self.nullable);
        self.row_is_null(idx)
    }

    pub fn is_nullable(&self) -> bool {
        self.nullable
    }

    pub fn get_fixed_size(&self) -> usize {
        self.fixed_size
    }

    pub(crate) fn append(
        &mut self,
        other: &ColumnBuffer,
        row_offset: usize,
        row_end_offset: usize,
    ) {
        if row_offset >= row_end_offset {
            return;
        }
        if let Some((_, is_null)) = other.const_state() {
            self.append_const_value(&other.data_buf, is_null, row_end_offset - row_offset);
            return;
        }
        self.ensure_materialized();
        if self.fixed_size > 0 {
            let other_data_offset = row_offset * self.fixed_size;
            let other_data_end_offset = row_end_offset * self.fixed_size;
            self.data_buf
                .extend_from_slice(&other.data_buf[other_data_offset..other_data_end_offset]);
        } else {
            let other_data_offset = other.offsets[row_offset] as usize;
            let other_data_end_offset = other.offsets[row_end_offset] as usize;
            let data_base_offset = self.data_buf.len() as u32;
            self.data_buf
                .extend_from_slice(&other.data_buf[other_data_offset..other_data_end_offset]);
            let update_start = self.offsets.len();
            self.offsets
                .extend_from_slice(&other.offsets[row_offset + 1..=row_end_offset]);
            if other_data_offset > data_base_offset as usize {
                let delta = other_data_offset as u32 - data_base_offset;
                for offset in &mut self.offsets[update_start..] {
                    *offset -= delta;
                }
            } else {
                let delta = data_base_offset - other_data_offset as u32;
                for offset in &mut self.offsets[update_start..] {
                    *offset += delta;
                }
            }
        }
        if self.nullable {
            // `self` is create from schema, `other` is create from table_meta with old
            // schema. Old schema in table_meta maybe not nullable. In this case, we should
            // extend the nulls with 0.
            if other.nullable {
                self.nulls
                    .extend_from_slice(&other.nulls[row_offset..row_end_offset]);
            } else {
                self.nulls
                    .resize(self.nulls.len() + row_end_offset - row_offset, 0);
            }
        }
    }

    pub(crate) fn truncate(&mut self, length: usize) {
        debug_assert!(self.length() >= length);
        if let Some((_, is_null)) = self.const_state() {
            if length == 0 {
                self.reset();
            } else {
                self.kind = ColumnBufferKind::Const {
                    len: length,
                    is_null,
                };
            }
            return;
        }
        if self.fixed_size > 0 {
            self.data_buf.truncate(length * self.fixed_size);
        } else {
            self.data_buf.truncate(self.offsets[length] as usize);
            self.offsets.truncate(length + 1);
        }
        if self.nullable {
            self.nulls.truncate(length);
        }
    }

    /// Retains only the elements specified by the predicate.
    ///
    /// In other words, remove all elements e for which f(&e) returns false.
    /// This method operates in place, visiting each element exactly once in the
    /// original order, and preserves the order of the retained elements.
    pub(crate) fn retain<F>(&mut self, mut f: F)
    where
        F: FnMut(usize) -> bool,
    {
        let length = self.length();
        if length == 0 {
            return;
        }
        if let Some((_, is_null)) = self.const_state() {
            let mut retained = 0;
            for idx in 0..length {
                if f(idx) {
                    retained += 1;
                }
            }
            if retained == 0 {
                self.reset();
            } else {
                self.kind = ColumnBufferKind::Const {
                    len: retained,
                    is_null,
                };
            }
            return;
        }

        if self.fixed_size > 0 {
            self.retain_rows_fixed_size(&mut f);
        } else {
            self.retain_rows_dynamic_size(&mut f);
        }
    }

    /// Retain implementation for fixed-size columns
    fn retain_rows_fixed_size<F>(&mut self, f: &mut F)
    where
        F: FnMut(usize) -> bool,
    {
        let mut write_idx = 0;
        for read_idx in 0..self.length() {
            if f(read_idx) {
                if write_idx != read_idx {
                    let src_start = read_idx * self.fixed_size;
                    let src_end = src_start + self.fixed_size;
                    let dst_start = write_idx * self.fixed_size;
                    self.data_buf.copy_within(src_start..src_end, dst_start);

                    if self.nullable {
                        self.nulls[write_idx] = self.nulls[read_idx];
                    }
                }
                write_idx += 1;
            }
        }

        self.data_buf.truncate(write_idx * self.fixed_size);
        if self.nullable {
            self.nulls.truncate(write_idx);
        }
    }

    /// Retain implementation for dynamic-size columns
    fn retain_rows_dynamic_size<F>(&mut self, f: &mut F)
    where
        F: FnMut(usize) -> bool,
    {
        let mut write_idx = 0;
        let mut write_data_pos = 0;

        self.offsets[0] = 0; // always starts from 0

        for read_idx in 0..self.length() {
            if f(read_idx) {
                let start = self.offsets[read_idx] as usize;
                let end = self.offsets[read_idx + 1] as usize;
                let len = end - start;

                if write_data_pos != start {
                    self.data_buf.copy_within(start..end, write_data_pos);
                }

                write_data_pos += len;
                write_idx += 1;
                self.offsets[write_idx] = write_data_pos as u32;

                if self.nullable {
                    self.nulls[write_idx - 1] = self.nulls[read_idx];
                }
            }
        }

        self.data_buf.truncate(write_data_pos);
        self.offsets.truncate(write_idx + 1);
        if self.nullable {
            self.nulls.truncate(write_idx);
        }
    }

    /// A data pack holds exactly the indexed row count. Metadata buffers can be
    /// followed by additional fields, returned to their caller as a suffix.
    pub(crate) fn parse<'a>(
        &mut self,
        mut buf: &'a [u8],
        pack_rows: Option<usize>,
    ) -> crate::table::Result<&'a [u8]> {
        let mut header = take_bytes(&mut buf, 8)?;
        if header.get_u16_le() != PACK_FORMAT || header.get_u16_le() != ENCODING_TYPE_NONE {
            return Err(Error::Other("unsupported columnar pack encoding".into()));
        }
        let rows = header.get_u32_le() as usize;
        let offsets = if self.fixed_size == 0 {
            take_bytes(&mut buf, (rows + 1) * 4)?
        } else {
            &[]
        };
        let data_len = if offsets.is_empty() {
            rows.checked_mul(self.fixed_size)
                .ok_or(Error::InvalidFileSize)?
        } else {
            (&offsets[rows * 4..]).get_u32_le() as usize
        };
        let data = take_bytes(&mut buf, data_len)?;
        let nulls = take_bytes(&mut buf, if self.nullable { rows } else { 0 })?;
        if pack_rows.is_some_and(|expected| rows != expected || !buf.is_empty()) {
            return Err(Error::InvalidFileSize);
        }

        if !offsets.is_empty() {
            self.offsets.resize(rows + 1, 0);
            bytemuck::cast_slice_mut(&mut self.offsets).copy_from_slice(offsets);
        }
        self.data_buf.clear();
        self.data_buf.extend_from_slice(data);
        self.nulls.clear();
        self.nulls.extend_from_slice(nulls);
        self.kind = ColumnBufferKind::Materialized;
        Ok(buf)
    }

    pub(crate) fn write_to(&self, buf: &mut Vec<u8>) {
        buf.clear();
        self.append_to(buf);
    }

    pub(crate) fn append_to(&self, buf: &mut Vec<u8>) {
        buf.put_u16_le(PACK_FORMAT);
        buf.put_u16_le(ENCODING_TYPE_NONE);
        buf.put_u32_le(self.length() as u32);
        match self.kind {
            ColumnBufferKind::Materialized => {
                if self.fixed_size == 0 {
                    buf.extend_from_slice(bytemuck::cast_slice(&self.offsets));
                }
                buf.extend_from_slice(&self.data_buf);
                buf.extend_from_slice(&self.nulls);
            }
            ColumnBufferKind::Const { len, is_null } => {
                if self.fixed_size == 0 {
                    let mut offset = 0_u32;
                    let step = if is_null {
                        0
                    } else {
                        self.data_buf.len() as u32
                    };
                    buf.reserve((len + 1) * 4);
                    for _ in 0..=len {
                        buf.put_u32_le(offset);
                        offset += step;
                    }
                }
                Self::append_const_data_bytes(buf, self.fixed_size, &self.data_buf, is_null, len);
                if self.nullable {
                    buf.resize(buf.len() + len, if is_null { 1 } else { 0 });
                }
            }
        }
    }

    fn write_var_u64<B: BufMut>(buf: &mut B, mut value: u64) {
        loop {
            if value < 0x80 {
                buf.put_u8(value as u8);
                break;
            } else {
                buf.put_u8(((value & 0x7F) | 0x80) as u8);
                value >>= 7;
            }
        }
    }

    fn compute_size_for_tiflash(&self, tp: FieldTypeTp, column_len: usize) -> usize {
        let data_size = match tp {
            FieldTypeTp::NewDecimal => {
                let item_size = match column_len {
                    0..=9 => 4,
                    10..=18 => 8,
                    19..=38 => 16,
                    39..=65 => 32,
                    _ => panic!("unsupported precision: {}", column_len),
                };
                item_size * self.length()
            }
            FieldTypeTp::String
            | FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::Geometry
            | FieldTypeTp::Blob
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob
            | FieldTypeTp::Json => self.data_size() + self.length() * 4,
            FieldTypeTp::Tiny => self.length(),
            FieldTypeTp::Short => self.length() * 2,
            FieldTypeTp::Int24 | FieldTypeTp::Long => self.length() * 4,
            FieldTypeTp::LongLong
            | FieldTypeTp::Double
            | FieldTypeTp::Date
            | FieldTypeTp::DateTime
            | FieldTypeTp::Timestamp
            | FieldTypeTp::NewDate
            | FieldTypeTp::Bit
            | FieldTypeTp::Set
            | FieldTypeTp::Duration => self.length() * 8,
            FieldTypeTp::Enum => self.length() * 2,
            FieldTypeTp::Float => self.length() * 4,
            FieldTypeTp::Year => self.length() * 2,
            FieldTypeTp::Null => self.length(),
            FieldTypeTp::TiDbVectorFloat32 => self.length() * 8 + self.length() * column_len * 4,
            FieldTypeTp::Unspecified => self.length(),
        };
        if self.is_nullable() {
            self.length() /* nulls map */ + data_size
        } else {
            data_size
        }
    }

    fn append_fixed_width_serialized<const SRC_WIDTH: usize, const DST_WIDTH: usize, F>(
        &self,
        buf: &mut Vec<u8>,
        mut encode: F,
    ) where
        F: FnMut([u8; SRC_WIDTH]) -> [u8; DST_WIDTH],
    {
        debug_assert!(
            self.fixed_size == SRC_WIDTH || self.fixed_size == 0,
            "unexpected fixed_size {} for src width {}",
            self.fixed_size,
            SRC_WIDTH
        );
        if let Some((len, is_null)) = self.const_state() {
            let start = buf.len();
            buf.resize(start + len * DST_WIDTH, 0);
            if is_null {
                return;
            }
            let src: [u8; SRC_WIDTH] = self.data_buf.as_slice().try_into().unwrap();
            let encoded = encode(src);
            for dst in buf[start..].chunks_exact_mut(DST_WIDTH) {
                dst.copy_from_slice(&encoded);
            }
            return;
        }
        let start = buf.len();
        buf.resize(start + self.length() * DST_WIDTH, 0);
        let out = &mut buf[start..];
        if self.nullable {
            if self.fixed_size == SRC_WIDTH {
                for ((src, dst), is_null) in self
                    .data_buf
                    .chunks_exact(SRC_WIDTH)
                    .zip(out.chunks_exact_mut(DST_WIDTH))
                    .zip(self.nulls.iter())
                {
                    if *is_null == 1 {
                        continue;
                    }
                    let src: [u8; SRC_WIDTH] = src.try_into().unwrap();
                    dst.copy_from_slice(&encode(src));
                }
            } else {
                let mut data_offset = 0;
                for (idx, dst) in out.chunks_exact_mut(DST_WIDTH).enumerate() {
                    if self.nulls[idx] == 1 {
                        continue;
                    }
                    let src: [u8; SRC_WIDTH] = self.data_buf[data_offset..data_offset + SRC_WIDTH]
                        .try_into()
                        .unwrap();
                    dst.copy_from_slice(&encode(src));
                    data_offset += SRC_WIDTH;
                }
                debug_assert_eq!(data_offset, self.data_buf.len());
            }
        } else {
            for (src, dst) in self
                .data_buf
                .chunks_exact(SRC_WIDTH)
                .zip(out.chunks_exact_mut(DST_WIDTH))
            {
                let src: [u8; SRC_WIDTH] = src.try_into().unwrap();
                dst.copy_from_slice(&encode(src));
            }
        }
    }
    // Used by proxy.
    pub fn serialize_for_tiflash(
        &self,
        buf: &mut Vec<u8>,
        tp: i32,           // column type
        is_unsigned: bool, // used by integer number types
        column_len: usize,
    ) {
        buf.clear();
        let tp = FieldTypeTp::from_i32(tp).unwrap();
        let target_size = self.compute_size_for_tiflash(tp, column_len);
        buf.reserve(target_size);
        if self.is_nullable() {
            self.append_nulls_to(buf, 0, self.length());
        }
        match tp {
            FieldTypeTp::NewDecimal => match column_len {
                0..=9 => self.append_fixed_width_serialized::<4, 4, _>(buf, |src| src),
                10..=18 => self.append_fixed_width_serialized::<8, 8, _>(buf, |src| src),
                19..=38 => self.append_fixed_width_serialized::<16, 16, _>(buf, |src| src),
                39..=65 => self.append_fixed_width_serialized::<32, 32, _>(buf, |src| src),
                _ => panic!("unsupported precision: {}", column_len),
            },
            FieldTypeTp::String
            | FieldTypeTp::VarChar
            | FieldTypeTp::VarString
            | FieldTypeTp::Geometry
            | FieldTypeTp::Blob
            | FieldTypeTp::TinyBlob
            | FieldTypeTp::MediumBlob
            | FieldTypeTp::LongBlob
            | FieldTypeTp::Json => {
                for idx in 0..self.length() {
                    match self.get_value(idx) {
                        Some(v) => {
                            let val_len = v.len() as u64;
                            Self::write_var_u64(buf, val_len);
                            buf.extend_from_slice(v);
                        }
                        None => {
                            buf.push(0);
                        }
                    }
                }
            }
            FieldTypeTp::Tiny => {
                if is_unsigned {
                    self.append_fixed_width_serialized::<8, 1, _>(buf, |src| {
                        (u64::from_le_bytes(src) as u8).to_le_bytes()
                    });
                } else {
                    self.append_fixed_width_serialized::<8, 1, _>(buf, |src| {
                        (i64::from_le_bytes(src) as i8).to_le_bytes()
                    });
                }
            }
            FieldTypeTp::Short => {
                if is_unsigned {
                    self.append_fixed_width_serialized::<8, 2, _>(buf, |src| {
                        (u64::from_le_bytes(src) as u16).to_le_bytes()
                    });
                } else {
                    self.append_fixed_width_serialized::<8, 2, _>(buf, |src| {
                        (i64::from_le_bytes(src) as i16).to_le_bytes()
                    });
                }
            }
            FieldTypeTp::Int24 | FieldTypeTp::Long => {
                if is_unsigned {
                    self.append_fixed_width_serialized::<8, 4, _>(buf, |src| {
                        (u64::from_le_bytes(src) as u32).to_le_bytes()
                    });
                } else {
                    self.append_fixed_width_serialized::<8, 4, _>(buf, |src| {
                        (i64::from_le_bytes(src) as i32).to_le_bytes()
                    });
                }
            }
            FieldTypeTp::LongLong
            | FieldTypeTp::Double
            | FieldTypeTp::Date
            | FieldTypeTp::DateTime
            | FieldTypeTp::Timestamp
            | FieldTypeTp::NewDate
            | FieldTypeTp::Bit
            | FieldTypeTp::Set
            | FieldTypeTp::Duration => match self.kind {
                ColumnBufferKind::Materialized => buf.extend_from_slice(&self.data_buf),
                ColumnBufferKind::Const { len, is_null } => Self::append_const_data_bytes(
                    buf,
                    self.fixed_size,
                    &self.data_buf,
                    is_null,
                    len,
                ),
            },
            FieldTypeTp::Enum => {
                self.append_fixed_width_serialized::<8, 2, _>(buf, |src| {
                    let i_val = u64::from_le_bytes(src);
                    // In TiFlash, enum16 is used to store enum values, so we need to
                    // convert the value to u16. In TiDB, enum legally can be to u16::MAX.
                    let enum_val: u16 = i_val.try_into().unwrap_or_else(|_| {
                        panic!("enum value {} out of range for tiflash enum16", i_val)
                    });
                    enum_val.to_le_bytes()
                });
            }

            FieldTypeTp::Float => {
                self.append_fixed_width_serialized::<8, 4, _>(buf, |src| {
                    (f64::from_le_bytes(src) as f32).to_le_bytes()
                });
            }
            FieldTypeTp::Year => {
                self.append_fixed_width_serialized::<8, 2, _>(buf, |src| {
                    (i64::from_le_bytes(src) as u16).to_le_bytes()
                });
            }
            FieldTypeTp::Null => {
                buf.resize(buf.len() + self.length(), 0);
            }
            FieldTypeTp::TiDbVectorFloat32 => {
                let dimension = column_len;
                let arr_len = (dimension as u64).to_le_bytes();
                for _ in 0..self.length() {
                    buf.extend_from_slice(&arr_len);
                }
                for idx in 0..self.length() {
                    match self.get_value(idx) {
                        Some(v) => {
                            // skip the first 4 bytes which is the length of the array
                            buf.extend_from_slice(&v[4..]);
                        }
                        None => {
                            buf.resize(buf.len() + dimension * 4, 0);
                        }
                    }
                }
            }
            FieldTypeTp::Unspecified => {}
        }
        debug!(
            "serialize_for_tiflash tp: {} length: {} data size: {}",
            tp,
            self.length(),
            buf.len()
        );
    }
}

pub(crate) fn is_virtual_generated_column(col_info: &ColumnInfo) -> bool {
    col_info.flag().contains(FieldTypeFlag::VIRTUAL_GENERATED)
}

pub struct Block {
    pub(crate) handles: ColumnBuffer,
    pub(crate) versions: ColumnBuffer,
    pub(crate) columns: Vec<ColumnBuffer>,
}

impl Block {
    pub fn new(schema: &Schema) -> Self {
        let handles = ColumnBuffer::new_from_col_info(&schema.handle_column);
        let versions = ColumnBuffer::new_from_col_info(&schema.version_column);
        let mut columns = vec![];
        for col_info in &schema.columns {
            if col_info.get_column_id() == schema.handle_column.get_column_id() {
                continue;
            }
            columns.push(ColumnBuffer::new_from_col_info(col_info));
        }
        Self {
            handles,
            versions,
            columns,
        }
    }

    // Also used in proxy kvengine.
    pub fn reset(&mut self) {
        self.handles.reset();
        self.versions.reset();
        self.columns.iter_mut().for_each(|col| col.reset());
    }

    pub(crate) fn truncate(&mut self, length: usize) {
        self.handles.truncate(length);
        self.versions.truncate(length);
        for col in &mut self.columns {
            col.truncate(length);
        }
    }

    /// Retains only the rows specified by the predicate.
    ///
    /// The predicate function receives the row index and should return true for
    /// rows to keep. This method operates in place and preserves the order
    /// of the retained rows.
    pub(crate) fn retain_rows<F>(&mut self, mut f: F)
    where
        F: FnMut(usize) -> bool,
    {
        let original_length = self.length();
        if original_length == 0 {
            return;
        }

        // Apply retain to handles
        self.handles.retain(&mut f);

        // Apply retain to versions
        self.versions.retain(&mut f);

        // Apply retain to all columns
        for col in &mut self.columns {
            col.retain(&mut f);
        }
    }

    pub(crate) fn append(&mut self, other: &Block, row_offset: usize, row_end_offset: usize) {
        self.handles
            .append(&other.handles, row_offset, row_end_offset);
        self.versions
            .append(&other.versions, row_offset, row_end_offset);
        for (col, other_col) in self.columns.iter_mut().zip(&other.columns) {
            col.append(other_col, row_offset, row_end_offset);
        }
    }

    pub fn length(&self) -> usize {
        self.handles.length()
    }

    pub fn total_byte_size(&self) -> u64 {
        let mut size = self.handles.total_byte_size() + self.versions.total_byte_size();
        for col in &self.columns {
            size = size.saturating_add(col.total_byte_size());
        }
        size
    }

    pub fn get_handle_buf(&self) -> &ColumnBuffer {
        &self.handles
    }

    pub fn get_version_buf(&self) -> &ColumnBuffer {
        &self.versions
    }

    pub fn get_columns(&self) -> &[ColumnBuffer] {
        &self.columns
    }

    /// Returns a column, accepting either version column ID for the MVCC
    /// buffer.
    pub fn get_column(&self, col_id: i64) -> &ColumnBuffer {
        if is_version_column(col_id) {
            return &self.versions;
        }
        for col in &self.columns {
            if col.col_id() == col_id as i32 {
                return col;
            }
        }
        unreachable!()
    }

    /// Compare all columns for tests.
    #[cfg(any(test, feature = "testexport"))]
    pub fn eq(&self, other: &Block) -> bool {
        fn col_eq(lhs: &ColumnBuffer, rhs: &ColumnBuffer) -> bool {
            lhs.col_id == rhs.col_id
                && lhs.nullable == rhs.nullable
                && lhs.fixed_size == rhs.fixed_size
                && lhs.length() == rhs.length()
                && (0..lhs.length()).all(|idx| {
                    lhs.is_nullable() == rhs.is_nullable()
                        && lhs.get_value(idx) == rhs.get_value(idx)
                        && (!lhs.is_nullable() || lhs.is_null(idx) == rhs.is_null(idx))
                        && (lhs.col_id != VERSION_COL_ID
                            || lhs.get_version(idx) == rhs.get_version(idx))
                })
        }

        col_eq(&self.handles, &other.handles)
            && col_eq(&self.versions, &other.versions)
            && self.columns.len() == other.columns.len()
            && self
                .columns
                .iter()
                .zip(other.columns.iter())
                .all(|(lhs, rhs)| col_eq(lhs, rhs))
    }

    /// Compares selected columns by column id for tests.
    ///
    /// It always compares row count. Handles & version comparison is
    /// controlled by `compare_handles`. Only columns whose ids are listed in
    /// `compare_col_ids` are compared; other columns are ignored.
    #[cfg(any(test, feature = "testexport"))]
    pub fn cols_eq(&self, other: &Block, compare_handles: bool, compare_col_ids: &[i64]) -> bool {
        fn col_eq(lhs: &ColumnBuffer, rhs: &ColumnBuffer) -> bool {
            lhs.col_id == rhs.col_id
                && lhs.nullable == rhs.nullable
                && lhs.fixed_size == rhs.fixed_size
                && lhs.length() == rhs.length()
                && (0..lhs.length()).all(|idx| {
                    lhs.get_value(idx) == rhs.get_value(idx)
                        && (!lhs.is_nullable() || lhs.is_null(idx) == rhs.is_null(idx))
                        && (lhs.col_id != VERSION_COL_ID
                            || lhs.get_version(idx) == rhs.get_version(idx))
                })
        }

        if self.length() != other.length() {
            return false;
        }
        if compare_handles {
            if !col_eq(&self.handles, &other.handles) {
                return false;
            }
            if !col_eq(&self.versions, &other.versions) {
                return false;
            }
        }

        for &col_id in compare_col_ids {
            let lhs = self.columns.iter().find(|c| c.col_id() as i64 == col_id);
            let rhs = other.columns.iter().find(|c| c.col_id() as i64 == col_id);
            match (lhs, rhs) {
                (Some(lhs), Some(rhs)) => {
                    if !col_eq(lhs, rhs) {
                        return false;
                    }
                }
                _ => return false,
            }
        }

        true
    }

    /// Sort rows by handle then version for tests.
    /// Not implemented in efficient way, only for test use.
    #[cfg(any(test, feature = "testexport"))]
    pub fn sort(&mut self) {
        let len = self.length();
        if len <= 1 {
            return;
        }

        let int_handle = self.handles.get_fixed_size() == 8;
        let mut order: Vec<usize> = (0..len).collect();
        order.sort_by(|&a, &b| {
            let handle_cmp = if int_handle {
                let lhs = self.handles.get_int_handle_value(a);
                let rhs = self.handles.get_int_handle_value(b);
                lhs.cmp(&rhs)
            } else {
                self.handles
                    .get_not_null_value(a)
                    .cmp(self.handles.get_not_null_value(b))
            };
            if handle_cmp != std::cmp::Ordering::Equal {
                return handle_cmp;
            }
            self.versions
                .get_version(a)
                .cmp(&self.versions.get_version(b))
        });

        let mut sorted_handles = ColumnBuffer::new(
            self.handles.col_id(),
            self.handles.get_fixed_size(),
            self.handles.is_nullable(),
        );
        let mut sorted_versions = ColumnBuffer::new(
            self.versions.col_id(),
            self.versions.get_fixed_size(),
            self.versions.is_nullable(),
        );
        let mut sorted_columns: Vec<ColumnBuffer> = self
            .columns
            .iter()
            .map(|col| ColumnBuffer::new(col.col_id(), col.get_fixed_size(), col.is_nullable()))
            .collect();

        for &idx in &order {
            sorted_handles.push_value(self.handles.get_not_null_value(idx));
            sorted_versions
                .push_version(self.versions.get_version(idx), self.versions.is_null(idx));
            for (src, dst) in self.columns.iter().zip(sorted_columns.iter_mut()) {
                if src.is_nullable() && src.is_null(idx) {
                    dst.push_null();
                } else {
                    dst.push_value(src.get_not_null_value(idx));
                }
            }
        }

        self.handles = sorted_handles;
        self.versions = sorted_versions;
        self.columns = sorted_columns;
    }
}

pub(crate) fn get_fixed_size(col_info: &ColumnInfo) -> usize {
    let tp = FieldTypeTp::from_i32(col_info.get_tp()).unwrap();
    match tp {
        FieldTypeTp::Float
        | FieldTypeTp::Tiny
        | FieldTypeTp::Short
        | FieldTypeTp::Int24
        | FieldTypeTp::Long
        | FieldTypeTp::Double
        | FieldTypeTp::Timestamp
        | FieldTypeTp::LongLong
        | FieldTypeTp::Date
        | FieldTypeTp::Duration
        | FieldTypeTp::Year
        | FieldTypeTp::DateTime
        | FieldTypeTp::NewDate
        | FieldTypeTp::Enum
        | FieldTypeTp::Set
        | FieldTypeTp::Bit => 8,
        FieldTypeTp::NewDecimal => 0,
        _ => 0,
    }
}

pub(crate) fn can_build_min_max(col_info: &ColumnInfo) -> bool {
    let tp = FieldTypeTp::from_i32(col_info.get_tp()).unwrap();
    matches!(
        tp,
        FieldTypeTp::Tiny
            | FieldTypeTp::Short
            | FieldTypeTp::Int24
            | FieldTypeTp::Long
            | FieldTypeTp::Float
            | FieldTypeTp::Double
            | FieldTypeTp::Timestamp
            | FieldTypeTp::LongLong
            | FieldTypeTp::Date
            | FieldTypeTp::Duration
            | FieldTypeTp::Year
            | FieldTypeTp::DateTime
            | FieldTypeTp::NewDate
            | FieldTypeTp::Enum
            | FieldTypeTp::NewDecimal
    )
}

pub(crate) fn get_nullable(col_info: &ColumnInfo) -> bool {
    is_virtual_generated_column(col_info) || !col_info.flag().contains(FieldTypeFlag::NOT_NULL)
}

pub(crate) fn get_unsigned(col_info: &ColumnInfo) -> bool {
    col_info.flag().contains(FieldTypeFlag::UNSIGNED)
}

pub(crate) fn get_primary_key(col_info: &ColumnInfo) -> bool {
    col_info.flag().contains(FieldTypeFlag::PRIMARY_KEY)
}

pub(crate) fn decompress_pack(pack: &[u8], out_buf: &mut AVec<u8>) -> crate::table::Result<()> {
    let checksum_off = pack.len().checked_sub(4).ok_or(Error::InvalidFileSize)?;
    let (body, mut checksum) = pack.split_at(checksum_off);
    if crc32fast::hash(body) != checksum.get_u32_le() {
        return Err(Error::InvalidChecksum("columnar pack".into()));
    }
    let (&compression, mut payload) = body.split_last().ok_or(Error::InvalidFileSize)?;
    if compression != LZ4_COMPRESSION {
        return Err(Error::Other(format!(
            "unknown columnar compression {compression}"
        )));
    }
    let len = payload
        .try_get_i32_le()
        .map_err(|_| Error::InvalidFileSize)?;
    // Each LZ4 match-length byte represents at most 255 output bytes.
    if len < 0 || len as usize > payload.len().saturating_mul(255) {
        return Err(Error::InvalidFileSize);
    }
    out_buf.resize(len as usize, 0);
    let written = lz4::block::decompress_to_buffer(payload, Some(len), out_buf)
        .map_err(|e| Error::Other(format!("invalid columnar LZ4 pack: {e}")))?;
    if written != out_buf.len() {
        return Err(Error::InvalidFileSize);
    }
    Ok(())
}

pub(crate) fn compress_pack(uncompressed_buf: &[u8], compressed_buf: &mut Vec<u8>) -> Vec<u8> {
    let compress_bound: i32 =
        unsafe { lz4::liblz4::LZ4_compressBound(uncompressed_buf.len() as i32) };
    compressed_buf.resize(compress_bound as usize + 4, 0);
    let size =
        lz4::block::compress_to_buffer(uncompressed_buf, None, true, compressed_buf).unwrap();
    let mut compressed_pack = Vec::with_capacity(size + 1 + 4);
    compressed_pack.extend_from_slice(&compressed_buf[..size]);
    compressed_pack.put_u8(LZ4_COMPRESSION);
    let checksum = crc32fast::hash(&compressed_pack);
    compressed_pack.put_u32_le(checksum);
    compressed_pack
}

#[derive(Clone, Default)]
pub(crate) struct ColumnarLevel {
    pub(crate) level: usize,
    pub(crate) files: Vec<ColumnarFile>,
}

impl ColumnarLevel {
    pub(crate) fn new(level: usize) -> Self {
        Self {
            level,
            files: vec![],
        }
    }

    pub(crate) fn sort(&mut self) {
        if self.level < 2 {
            self.files.sort_by(|a, b| {
                let a_snap_version = a.get_snap_version().unwrap();
                let b_snap_version = b.get_snap_version().unwrap();
                b_snap_version.cmp(&a_snap_version)
            })
        } else {
            self.files
                .sort_by(|a, b| a.get_smallest().cmp(&b.get_smallest()))
        }
    }

    /// L2 late materialization needs one stable physical-row namespace per
    /// file. Sorting is insufficient proof that the selected files do not
    /// overlap: an overlap would require merge/MVCC to choose between rows from
    /// two files before a deferred reference can be resolved.
    #[allow(dead_code)] // Consumed by the LM reader constructor added in the next phase.
    pub(crate) fn has_strictly_non_overlapping_files_for_table(&self, table_id: i64) -> bool {
        if self.level != 2 {
            return false;
        }
        let mut previous_biggest = None;
        for file in self.files.iter().filter(|file| file.has_table(table_id)) {
            if let Some(previous_biggest) = previous_biggest {
                if previous_biggest >= file.get_smallest() {
                    return false;
                }
            }
            previous_biggest = Some(file.get_biggest());
        }
        true
    }
}

#[derive(Clone)]
pub(crate) struct ColumnarLevels {
    pub(crate) unconverted_l0s: Vec<L0Table>,
    pub(crate) levels: Vec<ColumnarLevel>,
    pub(crate) l2_snap_version: SnapVersion,
}

impl ColumnarLevels {
    pub(crate) fn new() -> Self {
        Self {
            unconverted_l0s: vec![],
            levels: vec![
                ColumnarLevel::new(0),
                ColumnarLevel::new(1),
                ColumnarLevel::new(2),
            ],
            l2_snap_version: SnapVersion::zero(),
        }
    }

    pub(crate) fn sort(&mut self) {
        self.levels.iter_mut().for_each(|l| l.sort());
    }

    pub(crate) fn add_file(&mut self, level: usize, file: ColumnarFile) {
        self.levels[level].files.push(file);
    }

    pub(crate) fn retain(&mut self, f: impl Fn(&ColumnarFile) -> bool) {
        self.levels.iter_mut().for_each(|l| l.files.retain(&f));
    }
}

#[cfg(test)]
pub mod test_retain {
    use crate::table::columnar::{Block, ColumnBuffer, reader::tests::new_schema};
    #[test]
    fn test_retain_column() {
        use std::convert::TryInto;
        // unfixed-size, not nullable
        {
            let mut col = ColumnBuffer::new(1, 0, false);
            col.push_value(b"hello");
            col.push_value(b"bar");
            col.push_value(b"world");
            col.push_value(b"foo");
            col.push_value(b"fish");

            assert_eq!(col.length(), 5);

            let retain_mask: Vec<bool> = (0..col.length())
                .map(|i| match col.get_value(i) {
                    Some(data) => std::str::from_utf8(data).unwrap().contains('o'),
                    None => false,
                })
                .collect();

            col.retain(|i| retain_mask[i]);

            assert_eq!(col.length(), 3);

            let values: Vec<&str> = (0..col.length())
                .map(|i| std::str::from_utf8(col.get_value(i).unwrap()).unwrap())
                .collect();

            assert_eq!(values, vec!["hello", "world", "foo"]);
        }

        // fixed-size, not nullable
        {
            let mut col = ColumnBuffer::new(1, 8, false);
            col.push_value(&1u64.to_le_bytes());
            col.push_value(&2u64.to_le_bytes());
            col.push_value(&3u64.to_le_bytes());
            col.push_value(&4u64.to_le_bytes());
            col.push_value(&5u64.to_le_bytes());

            assert_eq!(col.length(), 5);

            let retain_mask: Vec<bool> = (0..col.length())
                .map(|i| match col.get_value(i) {
                    Some(bytes) => u64::from_le_bytes(bytes.try_into().unwrap()) % 2 == 1,
                    None => false,
                })
                .collect();

            col.retain(|i| retain_mask[i]);

            assert_eq!(col.length(), 3);

            let expected: Vec<u64> = vec![1, 3, 5];
            for i in 0..col.length() {
                let bytes = col.get_value(i).unwrap();
                let val = u64::from_le_bytes(bytes.try_into().unwrap());
                assert_eq!(val, expected[i]);
            }
        }

        // unfixed-size, nullable
        {
            let mut col = ColumnBuffer::new(1, 0, true);
            col.push_value(b"hello");
            col.push_null();
            col.push_value(b"world");
            col.push_value(b"foo");
            col.push_null();

            assert_eq!(col.length(), 5);

            let retain_mask: Vec<bool> = (0..col.length())
                .map(|i| match col.get_value(i) {
                    Some(data) => std::str::from_utf8(data).unwrap().contains('o'),
                    None => false,
                })
                .collect();

            col.retain(|i| retain_mask[i]);

            assert_eq!(col.length(), 3);
            let expected = ["hello", "world", "foo"];

            for i in 0..col.length() {
                let value = col.get_value(i).unwrap();
                assert_eq!(std::str::from_utf8(value).unwrap(), expected[i]);
            }
        }

        // unfixed-size, nullable, retain some values and some nulls
        {
            let mut col = ColumnBuffer::new(1, 0, true);
            col.push_value(b"hello");
            col.push_null();
            col.push_value(b"world");
            col.push_value(b"foo");
            col.push_null();

            assert_eq!(col.length(), 5);

            // retain values that contain 'o' OR retain nulls
            let retain_mask: Vec<bool> = (0..col.length())
                .map(|i| match col.get_value(i) {
                    Some(data) => std::str::from_utf8(data).unwrap().contains('o'),
                    None => true,
                })
                .collect();

            col.retain(|i| retain_mask[i]);

            assert_eq!(col.length(), 5);

            assert_eq!(
                col.get_value(0).map(|v| std::str::from_utf8(v).unwrap()),
                Some("hello")
            );
            assert!(col.get_value(1).is_none()); // null
            assert_eq!(
                col.get_value(2).map(|v| std::str::from_utf8(v).unwrap()),
                Some("world")
            );
            assert_eq!(
                col.get_value(3).map(|v| std::str::from_utf8(v).unwrap()),
                Some("foo")
            );
            assert!(col.get_value(4).is_none()); // null
        }

        // fixed-size, nullable
        {
            let mut col = ColumnBuffer::new(1, 8, true);
            col.push_value(&10u64.to_le_bytes());
            col.push_null();
            col.push_value(&15u64.to_le_bytes());
            col.push_value(&8u64.to_le_bytes());
            col.push_null();

            assert_eq!(col.length(), 5);

            let retain_mask: Vec<bool> = (0..col.length())
                .map(|i| match col.get_value(i) {
                    Some(bytes) => u64::from_le_bytes(bytes.try_into().unwrap()) >= 10,
                    None => false,
                })
                .collect();

            col.retain(|i| retain_mask[i]);

            assert_eq!(col.length(), 2);
            let expected = [10, 15];

            for i in 0..col.length() {
                let value = col.get_value(i).unwrap();
                assert_eq!(u64::from_le_bytes(value.try_into().unwrap()), expected[i]);
            }
        }

        // fixed-size, not nullable, remove all values by retain
        {
            let mut col = ColumnBuffer::new(1, 8, false);
            col.push_value(&1u64.to_le_bytes());
            col.push_value(&2u64.to_le_bytes());
            col.push_value(&3u64.to_le_bytes());

            assert_eq!(col.length(), 3);

            // remove all rows
            col.retain(|_| false);

            assert_eq!(col.length(), 0);
        }

        // unfixed-size, nullable, remove all values by retain
        {
            let mut col = ColumnBuffer::new(1, 0, true);
            col.push_value(b"hello");
            col.push_null();
            col.push_value(b"world");

            assert_eq!(col.length(), 3);

            // remove all rows
            col.retain(|_| false);

            assert_eq!(col.length(), 0);
        }
    }

    #[test]
    fn test_retain_block() {
        let handles: Vec<i64> = vec![0, 1, 2, 3, 4, 5, 6, 7, 8];
        let nulls = [false, true, false, true, false, true, false, true, false];
        let schema = new_schema(1, false);
        let mut block = Block::new(&schema);
        // 1 column is enough.
        block.columns.pop();
        for handle in handles {
            block.handles.push_value(&handle.to_le_bytes());
            block.versions.push_version(100, nulls[handle as usize]);
            block.columns[0].push_value(&666_u64.to_le_bytes());
        }

        let length = block.length() as i64;
        for i in 0..block.length() {
            assert_eq!(block.get_handle_buf().get_int_handle_value(i), i as i64);
            assert_eq!(
                block.columns[0].get_value(i).unwrap(),
                666_u64.to_le_bytes()
            );
            if i % 2 == 0 {
                assert_eq!(block.versions.get_value(i).unwrap(), 100_u64.to_le_bytes());
            } else {
                assert!(block.versions.get_value(i).is_none());
            }
        }

        let handles: Vec<_> = (0..block.handles.length())
            .map(|i| block.get_handle_buf().get_int_handle_value(i))
            .collect();

        // retain the rows which handles < length/2
        block.retain_rows(|row_idx| handles[row_idx] < length / 2);

        // check if the length is halved
        assert_eq!(block.handles.length() as i64, length / 2);
        assert_eq!(block.versions.length() as i64, length / 2);
        assert_eq!(block.columns[0].length() as i64, length / 2);

        // check if the value of handles is less than half of the length
        for i in 0..block.length() {
            let handle = block.get_handle_buf().get_int_handle_value(i);
            assert!(
                handle < length / 2,
                "handle value {} at index {} is not < {}",
                handle,
                i,
                length / 2
            );

            assert_eq!(
                block.columns[0].get_value(i).unwrap(),
                666_u64.to_le_bytes()
            );
            if i % 2 == 0 {
                assert_eq!(block.versions.get_value(i).unwrap(), 100_u64.to_le_bytes());
            } else {
                assert!(block.versions.get_value(i).is_none());
            }
        }
    }
}

#[cfg(test)]
mod test_serialize_for_tiflash {
    use tidb_query_datatype::FieldTypeTp;

    use super::{ColumnBuffer, ColumnBufferKind, HANDLE_COL_ID, PackOffsets, VERSION_COL_ID};

    #[test]
    fn test_columnar_pack_rejects_corruption() {
        let mut compressed = super::compress_pack(b"column values", &mut Vec::new());
        let mut decoded = aligned_vec::avec![];
        super::decompress_pack(&compressed, &mut decoded).unwrap();
        assert_eq!(&decoded[..], b"column values");
        compressed[0] ^= 1;
        assert!(matches!(
            super::decompress_pack(&compressed, &mut decoded),
            Err(super::Error::InvalidChecksum(_))
        ));
        super::decompress_pack(&[], &mut decoded).unwrap_err();

        let checksum_offset = compressed.len() - 4;
        let (body, checksum) = compressed.split_at_mut(checksum_offset);
        body[..4].copy_from_slice(&14u32.to_le_bytes());
        checksum.copy_from_slice(&crc32fast::hash(body).to_le_bytes());
        assert!(matches!(
            super::decompress_pack(&compressed, &mut decoded),
            Err(super::Error::InvalidFileSize)
        ));
    }

    #[test]
    fn test_append_const_value_for_int_handle_zero() {
        let mut col = ColumnBuffer::new(HANDLE_COL_ID, 8, false);
        col.append_const_value(&0_i64.to_le_bytes(), false, 4);

        assert_eq!(col.length(), 4);
        assert_eq!(col.data_buf.len(), 8);
        assert!(matches!(
            col.kind,
            ColumnBufferKind::Const {
                len: 4,
                is_null: false
            }
        ));
        for i in 0..4 {
            assert_eq!(col.get_int_handle_value(i), 0);
        }
    }

    #[test]
    fn test_append_const_value_for_common_handle_empty() {
        let mut col = ColumnBuffer::new(HANDLE_COL_ID, 0, false);
        col.append_const_value(&[], false, 3);

        assert_eq!(col.length(), 3);
        assert!(col.data_buf.is_empty());
        assert_eq!(col.offsets, vec![0]);
        assert!(matches!(
            col.kind,
            ColumnBufferKind::Const {
                len: 3,
                is_null: false
            }
        ));
        for i in 0..3 {
            assert_eq!(col.get_not_null_value(i), b"");
        }
    }

    #[test]
    fn test_append_const_value_for_version_column() {
        let mut col = ColumnBuffer::new(VERSION_COL_ID, 8, true);
        col.append_const_value(&0_u64.to_le_bytes(), false, 2);

        assert_eq!(col.length(), 2);
        assert_eq!(col.data_buf.len(), 8);
        assert!(col.nulls.is_empty());
        assert!(matches!(
            col.kind,
            ColumnBufferKind::Const {
                len: 2,
                is_null: false
            }
        ));
        for i in 0..2 {
            assert_eq!(col.get_version(i), 0);
            assert!(!col.is_null(i));
        }
    }

    #[test]
    fn test_append_const_value_with_different_value_materializes() {
        let mut col = ColumnBuffer::new(HANDLE_COL_ID, 8, false);
        col.append_const_value(&1_i64.to_le_bytes(), false, 2);
        col.append_const_value(&2_i64.to_le_bytes(), false, 1);

        assert!(matches!(col.kind, ColumnBufferKind::Materialized));
        assert_eq!(col.length(), 3);
        assert_eq!(col.data_buf.len(), 24);
        assert_eq!(col.get_int_handle_value(0), 1);
        assert_eq!(col.get_int_handle_value(1), 1);
        assert_eq!(col.get_int_handle_value(2), 2);
    }

    #[test]
    fn test_append_const_value_with_same_value_stays_const() {
        let mut col = ColumnBuffer::new(HANDLE_COL_ID, 8, false);
        col.append_const_value(&7_i64.to_le_bytes(), false, 2);
        col.append_const_value(&7_i64.to_le_bytes(), false, 3);

        assert!(matches!(
            col.kind,
            ColumnBufferKind::Const {
                len: 5,
                is_null: false
            }
        ));
        assert_eq!(col.data_buf.len(), 8);
        for i in 0..5 {
            assert_eq!(col.get_int_handle_value(i), 7);
        }
    }

    #[test]
    fn test_serialize_for_tiflash_enum_uses_enum16_layout() {
        let mut col = ColumnBuffer::new(1, 8, true);
        col.push_value(&1_u64.to_le_bytes());
        col.push_null();
        col.push_value(&7_u64.to_le_bytes());

        let mut buf = Vec::new();
        col.serialize_for_tiflash(&mut buf, FieldTypeTp::Enum as i32, false, 0);

        let mut expected = vec![0, 1, 0];
        expected.extend_from_slice(&1_i16.to_le_bytes());
        expected.extend_from_slice(&0_i16.to_le_bytes());
        expected.extend_from_slice(&7_i16.to_le_bytes());
        assert_eq!(buf, expected);
    }

    #[test]
    fn test_serialize_for_tiflash_tiny_preserves_null_map() {
        let mut col = ColumnBuffer::new(1, 8, true);
        col.push_value(&1_i64.to_le_bytes());
        col.push_null();
        col.push_value(&(-2_i64).to_le_bytes());

        let mut buf = Vec::new();
        col.serialize_for_tiflash(&mut buf, FieldTypeTp::Tiny as i32, false, 0);

        assert_eq!(buf, vec![0, 1, 0, 1, 0, 254]);
    }

    #[test]
    fn test_serialize_for_tiflash_decimal_preserves_null_map() {
        let mut col = ColumnBuffer::new(1, 0, true);
        col.push_value(&[1; 16]);
        col.push_null();
        col.push_value(&[2; 16]);

        let mut buf = Vec::new();
        col.serialize_for_tiflash(&mut buf, FieldTypeTp::NewDecimal as i32, false, 20);

        let mut expected = vec![0, 1, 0];
        expected.extend_from_slice(&[1; 16]);
        expected.extend_from_slice(&[0; 16]);
        expected.extend_from_slice(&[2; 16]);
        assert_eq!(buf, expected);
    }

    #[test]
    fn test_serialize_for_tiflash_const_tiny() {
        let mut col = ColumnBuffer::new(1, 8, true);
        col.append_const_value(&5_i64.to_le_bytes(), false, 3);

        let mut buf = Vec::new();
        col.serialize_for_tiflash(&mut buf, FieldTypeTp::Tiny as i32, false, 0);

        assert_eq!(buf, vec![0, 0, 0, 5, 5, 5]);
    }

    #[test]
    fn test_find_pack_idx_uses_column_local_physical_row_offsets() {
        let mut offsets = PackOffsets::default();
        offsets.push(100, 3);
        offsets.push(200, 7);
        offsets.push(300, 10);

        assert_eq!(offsets.find_pack_idx(0), Some(0));
        assert_eq!(offsets.find_pack_idx(2), Some(0));
        assert_eq!(offsets.find_pack_idx(3), Some(1));
        assert_eq!(offsets.find_pack_idx(6), Some(1));
        assert_eq!(offsets.find_pack_idx(7), Some(2));
        assert_eq!(offsets.find_pack_idx(9), Some(2));
        assert_eq!(offsets.find_pack_idx(10), None);
    }

    #[test]
    fn test_legacy_min_max_parse() {
        use tipb::ColumnInfo;

        use super::{ColumnMeta, Error, FieldTypeFlag, MinMaxIndex, compress_pack};

        // Exact NOT NULL DECIMAL MinMax bytes emitted by legacy push_null (f7aee16b0b).
        const LEGACY_DECIMAL: &[u8] = &[
            1, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0,
        ];
        let encode = |fixed, nullable, bounds: &[Option<(i64, i64)>], legacy| {
            let mut idx = MinMaxIndex::new(1, fixed, nullable);
            for b in bounds {
                idx.push_has_null(nullable && b.is_none());
                if let Some((min, max)) = b {
                    idx.push_value(&min.to_le_bytes());
                    idx.push_value(&max.to_le_bytes());
                } else {
                    idx.push_null();
                    idx.push_null();
                }
                idx.push_has_value(b.is_some());
            }
            let mut buf = Vec::new();
            idx.write_to(&mut buf);
            if legacy && !nullable {
                let extra = bounds.iter().filter(|b| b.is_none()).count() * 2;
                let pos = buf.len() - bounds.len() * 2;
                buf.splice(pos..pos, std::iter::repeat_n(1u8, extra));
            }
            buf
        };
        let expect_err = |fixed, nullable, raw: &[u8]| {
            assert!(matches!(
                MinMaxIndex::new(1, fixed, nullable).parse(raw),
                Err(Error::InvalidFileSize)
            ));
        };

        // The exact legacy DECIMAL fixture and current layout both round-trip
        // through compressed ColumnMeta with checksum and pack-count checks.
        assert_eq!(encode(0, false, &[None], true), LEGACY_DECIMAL);
        let mut col_info = ColumnInfo::new();
        col_info.set_column_id(1);
        col_info.set_tp(FieldTypeTp::NewDecimal as i32);
        col_info.set_flag(FieldTypeFlag::NOT_NULL.bits() as i32);
        let encode_col_meta = |compressed_min_max_pack| {
            let mut meta = ColumnMeta::new(col_info.clone(), false);
            meta.pack_offsets.push(16, 2);
            meta.compressed_min_max_pack = compressed_min_max_pack;
            let mut buf = Vec::new();
            meta.write_to(&mut buf);
            buf
        };
        let parse_col_meta = |raw: &[u8]| {
            let buf = encode_col_meta(compress_pack(raw, &mut Vec::new()));
            ColumnMeta::parse(&buf).map(|(m, rest)| {
                assert!(rest.is_empty());
                m.min_max.unwrap()
            })
        };
        for raw in [LEGACY_DECIMAL, &encode(0, false, &[None], false)] {
            let mm = parse_col_meta(raw).unwrap();
            assert_eq!((mm.has_null_marks, mm.has_value_marks), (vec![0], vec![0]));
        }
        assert!(matches!(
            parse_col_meta(&encode(0, false, &[None, None], true)),
            Err(Error::InvalidFileSize)
        ));
        let mut corrupted = compress_pack(LEGACY_DECIMAL, &mut Vec::new());
        corrupted[0] ^= 1;
        assert!(matches!(
            ColumnMeta::parse(&encode_col_meta(corrupted)),
            Err(Error::InvalidChecksum(_))
        ));

        // Multi-pack DECIMAL and mixed numeric bounds retain marks and pruning
        // across legacy, current NOT NULL, and nullable layouts.
        for (fixed, bounds) in [
            (0, [None, None, None]),
            (8, [None, Some((10, 20)), None]),
            (8, [Some((1, 2)), None, Some((30, 40))]),
        ] {
            for (nullable, legacy) in [(false, true), (false, false), (true, false)] {
                let mut idx = MinMaxIndex::new(1, fixed, nullable);
                idx.parse(&encode(fixed, nullable, &bounds, legacy))
                    .unwrap();
                let exp_null: Vec<u8> = bounds
                    .iter()
                    .map(|b| (nullable && b.is_none()) as u8)
                    .collect();
                let exp_val: Vec<u8> = bounds.iter().map(|b| b.is_some() as u8).collect();
                assert_eq!(
                    (&idx.has_null_marks, &idx.has_value_marks),
                    (&exp_null, &exp_val)
                );
                if fixed == 8 {
                    for (p, b) in bounds.iter().enumerate() {
                        assert_eq!(
                            idx.check_less(p, &25i64.to_le_bytes(), FieldTypeTp::LongLong, false),
                            b.is_some_and(|(min, _)| min < 25)
                        );
                    }
                }
            }
        }

        // Reject incomplete bounds or marks, odd bound counts, and malformed
        // legacy maps. Nullable buffers already contain their full null map.
        for fixed in [0, 8] {
            let current = encode(fixed, false, &[None], false);
            let bounds_end = current.len() - 2;
            for len in [0, 7, bounds_end - 1, bounds_end, bounds_end + 1] {
                expect_err(fixed, false, &current[..len]);
            }
            let mut odd = MinMaxIndex::new(1, fixed, false);
            odd.push_null();
            odd.push_has_null(false);
            odd.push_has_value(false);
            let mut raw = Vec::new();
            odd.write_to(&mut raw);
            expect_err(fixed, false, &raw);

            for extra in [&[1][..], &[1, 1, 1], &[0, 1], &[1, 2]] {
                let mut raw = current.clone();
                raw.splice(bounds_end..bounds_end, extra.iter().copied());
                expect_err(fixed, false, &raw);
            }

            let mut raw = encode(fixed, true, &[None], false);
            let marks_start = raw.len() - 2;
            raw.splice(marks_start..marks_start, [1, 1]);
            expect_err(fixed, true, &raw);
        }
        let mut raw = encode(8, false, &[Some((10, 11)), None], true);
        *raw.last_mut().unwrap() = 1;
        expect_err(8, false, &raw);
    }
}
