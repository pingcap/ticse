use std::{
    cmp::{min, Ordering},
    collections::HashMap,
    iter::Iterator as StdIterator,
    ops::Deref,
    sync::Arc,
};

use bstr::ByteSlice;
use bytes::Buf;
use codec::number::NumberDecoder;
use schema::schema::ColumnInfo;
use tidb_query_datatype::{codec::Datum, expr::EvalContext};

use crate::{
    table::{
        columnar::{
            builder::{Bitmap, COLUMNAR_MAGIC_NUMBER, PACK_ENTRIES, PACK_TYPE_NULL_BITMAP},
            row_decoder::RowDecoder,
        },
        parse_prop_data,
        sstable::{
            File, PROP_KEY_BIGGEST, PROP_KEY_L0_VERSION, PROP_KEY_MAX_TS, PROP_KEY_SMALLEST,
        },
        InnerKey, TableExt,
    },
    Iterator,
};

pub type ColumnType = u8;

pub const COLUMN_TYPE_I64: ColumnType = 0;
pub const COLUMN_TYPE_F32: ColumnType = 1;
pub const COLUMN_TYPE_BYTES: ColumnType = 2;
pub const COLUMN_TYPE_DECIMAL: ColumnType = 3;
pub const COLUMN_TYPE_BYTE: ColumnType = 4; // Deleted/Tombstone mark column.

pub const COLUMN_NORMAL_FLAG: u8 = 0;
pub const COLUMN_DEL_FLAG: u8 = 1;
pub const COLUMN_TOMBSTONE_FLAG: u8 = 2;

pub const EXTRA_HANDLE_COL_ID: i32 = -1;
pub const VERSION_COL_ID: i32 = -1024;
pub const TAG_COL_ID: i32 = -1025;
pub const COL_ID_OFFSET: usize = 3;

const COLUMNAR_EMPTY_VEC: &[u8] = &[];

#[derive(Default, Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct Schema {
    pub keyspace_id: u32,
    pub table_id: i64,
    pub columns: Vec<(i32, ColumnType, Option<ColumnInfo>)>,
}

#[derive(Clone)]
pub struct ColumnarFile {
    core: Arc<ColumnarFileCore>,
}

impl Deref for ColumnarFile {
    type Target = ColumnarFileCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

impl ColumnarFile {
    pub fn new(file: Arc<dyn File>) -> Self {
        Self {
            core: Arc::new(ColumnarFileCore::new(file)),
        }
    }

    pub(crate) fn new_reader(
        &self,
        table_id: i64,
        read_schema: Option<&Schema>,
    ) -> ColumnarFileReader {
        for (tbl_idx_off, tbl_idx) in self.core.tables.iter().enumerate() {
            if tbl_idx.schema.table_id == table_id {
                let first = tbl_idx.column_indexes.values().next().unwrap();
                let num_packs = first.end_offsets.len();
                let read_schema = if let Some(read_schema) = read_schema {
                    read_schema
                } else {
                    &tbl_idx.schema
                };
                let mut cols = read_schema.columns.clone();
                // replace the extra handle id with the actual handle id if the table pk is
                // handle.
                cols[0] = tbl_idx.schema.columns[0].clone();
                let mut pack = Pack::default();
                pack.columns = Vec::with_capacity(cols.len());
                for (column_id, ..) in &cols {
                    if !tbl_idx.column_indexes.contains_key(column_id) {
                        pack.columns.push(ColumnPack::default());
                        continue;
                    }
                    let column_idx = &tbl_idx.column_indexes[column_id];
                    let column_pack =
                        ColumnPack::new_with_capacity(column_idx.col_type, PACK_ENTRIES);
                    pack.columns.push(column_pack);
                }
                let read_cols_map = cols
                    .iter()
                    .enumerate()
                    .map(|(i, (col_id, ..))| (*col_id, i))
                    .collect::<HashMap<i32, usize>>();
                let read_cols_default = cols
                    .iter()
                    .filter(|(_, _, ci)| ci.is_some())
                    .map(|(col_id, _, ci)| {
                        let default_value = ci.as_ref().unwrap().get_default_value(false).unwrap();
                        (*col_id, default_value)
                    })
                    .collect::<HashMap<i32, Datum>>();
                info!(
                    "new columnar reader, table_id: {}, num_packs: {}",
                    table_id, num_packs
                );
                return ColumnarFileReader {
                    columnar_file: self.clone(),
                    tbl_idx_off,
                    read_cols: cols,
                    read_cols_map,
                    read_cols_default,
                    pack_idx: 0,
                    pack,
                    pack_valid: false,
                    num_packs,
                    compressed_buf: vec![],
                    row_idx: 0,
                };
            }
        }
        panic!("table {} not found", table_id)
    }

    pub(crate) fn new_all_readers(
        &self,
        read_schemas: Option<&HashMap<i64, Schema>>,
    ) -> Vec<ColumnarFileReader> {
        let mut all_readers = vec![];
        for (tbl_idx_off, tbl_idx) in self.core.tables.iter().enumerate() {
            let first = tbl_idx.column_indexes.values().next().unwrap();
            let num_packs = first.end_offsets.len();
            let read_schema = if let Some(read_schemas) = read_schemas {
                read_schemas.get(&tbl_idx.schema.table_id).unwrap()
            } else {
                &tbl_idx.schema
            };
            let mut cols = read_schema.columns.clone();
            cols[0] = tbl_idx.schema.columns[0].clone();
            let mut pack = Pack::default();
            pack.columns = Vec::with_capacity(cols.len());
            for (column_id, ..) in &cols {
                if !tbl_idx.column_indexes.contains_key(column_id) {
                    pack.columns.push(ColumnPack::default());
                    continue;
                }
                let column_idx = &tbl_idx.column_indexes[column_id];
                let column_pack = ColumnPack::new_with_capacity(column_idx.col_type, PACK_ENTRIES);
                pack.columns.push(column_pack);
            }
            let read_cols_map = cols
                .iter()
                .enumerate()
                .map(|(i, (col_id, ..))| (*col_id, i))
                .collect::<HashMap<i32, usize>>();
            let read_cols_default = cols
                .iter()
                .filter(|(_, _, ci)| ci.is_some())
                .map(|(col_id, _, ci)| {
                    let default_value = ci.as_ref().unwrap().get_default_value(false).unwrap();
                    (*col_id, default_value)
                })
                .collect::<HashMap<i32, Datum>>();
            all_readers.push(ColumnarFileReader {
                columnar_file: self.clone(),
                tbl_idx_off,
                read_cols: cols,
                read_cols_map,
                read_cols_default,
                pack_idx: 0,
                pack,
                pack_valid: false,
                num_packs,
                compressed_buf: vec![],
                row_idx: 0,
            });
        }
        all_readers
    }
}

pub struct ColumnarFileCore {
    file: Arc<dyn File>,
    pub smallest_key: Vec<u8>,
    pub biggest_key: Vec<u8>,
    pub tables: Vec<TableIndex>,
    pub max_ts: u64,
    pub l0_version: u64,
}

impl ColumnarFileCore {
    fn new(file: Arc<dyn File>) -> Self {
        let size = file.size();
        let footer_length = 12usize;
        let footer = file
            .read(size - footer_length as u64, footer_length)
            .unwrap();
        let magic_number = (&footer[footer_length - 4..]).get_u32_le();
        assert_eq!(magic_number, COLUMNAR_MAGIC_NUMBER);
        let props_length = (&footer[footer_length - 8..]).get_u32_le() as u64;
        let idx_length = (&footer[footer_length - 12..]).get_u32_le() as u64;
        let idx_offset = size - footer_length as u64 - props_length - idx_length;
        let idx_props_data = file
            .read(idx_offset, (idx_length + props_length) as usize)
            .unwrap();
        let mut props_data_buf = &idx_props_data[idx_length as usize..];
        let mut start_key = vec![];
        let mut end_key = vec![];
        let mut max_ts = 0u64;
        let mut l0_version = 0u64;
        while !props_data_buf.is_empty() {
            let (key, mut val, remain) = parse_prop_data(props_data_buf);
            props_data_buf = remain;
            if key == PROP_KEY_SMALLEST.as_bytes() {
                start_key = val.to_vec();
            } else if key == PROP_KEY_BIGGEST.as_bytes() {
                end_key = val.to_vec();
            } else if key == PROP_KEY_MAX_TS.as_bytes() {
                max_ts = val.read_u64_le().unwrap();
            } else if key == PROP_KEY_L0_VERSION.as_bytes() {
                l0_version = val.read_u64_le().unwrap();
            }
        }
        let mut idx_data_buf = &idx_props_data[..idx_length as usize];
        let mut tables = vec![];
        while !idx_data_buf.is_empty() {
            let table_idx_length = idx_data_buf.get_u32_le() as usize;
            let mut table_idx_data_buf = &idx_data_buf[..table_idx_length];
            idx_data_buf = &idx_data_buf[table_idx_length..];
            let mut tbl_idx = TableIndex::default();
            tbl_idx.schema.keyspace_id = table_idx_data_buf.get_u32_le();
            tbl_idx.schema.table_id = table_idx_data_buf.get_i64_le();
            let pack_handles_len = table_idx_data_buf.get_u32_le() as usize;
            let mut pack_handles_buf = &table_idx_data_buf[..pack_handles_len];
            table_idx_data_buf = &table_idx_data_buf[pack_handles_len..];
            while pack_handles_buf.len() > 8 {
                tbl_idx.pack_int_handles.push(pack_handles_buf.get_i64_le());
            }
            tbl_idx.pack_max_int_handle = pack_handles_buf.get_i64_le();
            while !table_idx_data_buf.is_empty() {
                let column_idx_length = table_idx_data_buf.get_u32_le() as usize;
                let mut column_idx_data_buf = &table_idx_data_buf[..column_idx_length];
                table_idx_data_buf = &table_idx_data_buf[column_idx_length..];
                let mut col_idx = ColumnIndex::default();
                col_idx.col_id = column_idx_data_buf.get_i32_le();
                col_idx.col_type = column_idx_data_buf.get_u8();
                col_idx.col_start_offset = column_idx_data_buf.get_u32_le();
                col_idx.col_row_count = column_idx_data_buf.get_u32_le();
                col_idx.col_offset = column_idx_data_buf.get_u32_le();
                col_idx.end_offsets = Vec::with_capacity(column_idx_data_buf.len() / 4);
                while !column_idx_data_buf.is_empty() {
                    col_idx.end_offsets.push(column_idx_data_buf.get_u32_le());
                }
                tbl_idx
                    .schema
                    .columns
                    .push((col_idx.col_id, col_idx.col_type, None)); // TODO: persist default value.
                tbl_idx.column_indexes.insert(col_idx.col_id, col_idx);
            }
            tables.push(tbl_idx);
        }
        Self {
            file,
            smallest_key: start_key,
            biggest_key: end_key,
            tables,
            max_ts,
            l0_version,
        }
    }

    pub fn id(&self) -> u64 {
        self.file.id()
    }

    pub fn has_column(&self, table_id: i64, column_id: i32) -> bool {
        for table in &self.tables {
            if table.schema.table_id == table_id {
                return table.column_indexes.contains_key(&column_id);
            }
        }
        false
    }

    pub fn size(&self) -> u64 {
        self.file.size()
    }
}

impl TableExt for ColumnarFile {
    fn smallest(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.smallest_key)
    }

    fn biggest(&self) -> InnerKey<'_> {
        InnerKey::from_inner_buf(&self.biggest_key)
    }
}

#[derive(Default, Debug)]
pub struct TableIndex {
    pub schema: Schema,
    pub column_indexes: HashMap<i32, ColumnIndex>,
    pub pack_int_handles: Vec<i64>,
    pub pack_max_int_handle: i64,
}

#[derive(Default, Debug)]
pub struct ColumnIndex {
    pub(crate) col_id: i32,
    pub(crate) col_type: ColumnType,
    pub(crate) col_start_offset: u32, // The start row_idx offset of the column.
    pub(crate) col_row_count: u32,
    pub(crate) col_offset: u32,
    pub(crate) end_offsets: Vec<u32>,
}

pub struct ColumnarFileReader {
    pub(crate) columnar_file: ColumnarFile,
    pub(crate) tbl_idx_off: usize,
    pub(crate) read_cols: Vec<(i32, u8, Option<ColumnInfo>)>,
    pub(crate) read_cols_map: HashMap<i32, usize>, // column_id -> column offset in read_cols
    pub(crate) read_cols_default: HashMap<i32, Datum>,
    pub(crate) pack_idx: usize,
    pub(crate) pack: Pack,
    pub(crate) pack_valid: bool,
    pub(crate) num_packs: usize,
    pub(crate) compressed_buf: Vec<u8>,
    pub(crate) row_idx: usize,
}

impl ColumnarReader for ColumnarFileReader {
    fn rewind(&mut self) {
        self.pack_idx = 0;
        self.row_idx = 0;
        self.load_pack();
    }

    fn seek(&mut self, handle: i64) {
        let table_idx = &self.columnar_file.tables[self.tbl_idx_off];
        if table_idx.pack_max_int_handle < handle {
            self.pack_valid = false;
            return;
        }
        let pack_idx = table_idx
            .pack_int_handles
            .binary_search(&handle)
            .unwrap_or_else(|e| e.saturating_sub(1));
        if pack_idx >= self.num_packs {
            panic!(
                "seek handle {}, pack_int_handles {:?} invalid pack_idx {}, num_packs {}",
                handle, table_idx.pack_int_handles, pack_idx, self.num_packs
            );
        }
        if !self.pack_valid || self.pack_idx != pack_idx {
            self.pack_idx = pack_idx;
            info!("seek handle {}, pack_idx {}", handle, pack_idx);
            self.load_pack();
        }
        let handle_column = &self.pack.columns[0];
        self.row_idx = handle_column.seek_int(handle);
    }

    fn next(&mut self) {
        self.row_idx += 1;
        if self.row_idx >= self.pack.columns[0].count {
            self.next_pack();
        }
        while self.is_deleted() {
            self.row_idx += 1;
            if self.row_idx >= self.pack.columns[0].count {
                self.next_pack();
            }
        }
    }

    fn valid(&self) -> bool {
        self.pack_valid
    }

    fn get_bytes(&self, col_off: usize) -> &[u8] {
        if col_off < COL_ID_OFFSET {
            let column = &self.pack.columns[col_off];
            return column.get_bytes(self.row_idx);
        }
        let col_id = self.column_id(col_off);
        if !self.columnar_file.tables[self.tbl_idx_off]
            .column_indexes
            .contains_key(&col_id)
        {
            let default_value = self.read_cols_default.get(&col_id).unwrap();
            // TODO: if default value is null and the column not exist in columnar file,
            // fill with empty bytes.
            if default_value.is_null() {
                return COLUMNAR_EMPTY_VEC;
            }
        }
        let column = &self.pack.columns[col_off];
        let column_idx = &self.columnar_file.tables[self.tbl_idx_off].column_indexes[&col_id];
        let col_start_offset = column_idx.col_start_offset as usize;
        // The column is added by alter table after some fields written.
        if self.row_idx < col_start_offset {
            let default_value = self.read_cols_default.get(&col_id).unwrap();
            let value = default_value.as_slice().unwrap().unwrap();
            return value;
        }
        column.get_bytes(self.row_idx - col_start_offset)
    }

    fn get_int(&self, col_off: usize) -> i64 {
        if col_off < COL_ID_OFFSET {
            let column = &self.pack.columns[col_off];
            return column.get_int(self.row_idx);
        }
        let col_id = self.column_id(col_off);
        let ci = &self.read_cols[col_off].2;
        assert!(ci.is_some());

        if !self.columnar_file.tables[self.tbl_idx_off]
            .column_indexes
            .contains_key(&col_id)
        {
            let default_value = ci.as_ref().unwrap().get_default_value(false).unwrap();
            if default_value.is_null() {
                return 0;
            }
        }
        let column = &self.pack.columns[col_off];
        let column_idx = &self.columnar_file.tables[self.tbl_idx_off].column_indexes[&col_id];
        let col_start_offset = column_idx.col_start_offset as usize;
        if self.row_idx < col_start_offset {
            let default_value = ci.as_ref().unwrap().get_default_value(false).unwrap();
            return default_value.into_i64(&mut EvalContext::default()).unwrap();
        }
        column.get_int(self.row_idx - col_start_offset)
    }

    fn is_null(&self, col_off: usize) -> bool {
        if col_off < COL_ID_OFFSET {
            let column = &self.pack.columns[col_off];
            assert!(!column.is_null(self.row_idx));
        }
        let col_id = self.column_id(col_off);
        if !self.columnar_file.tables[self.tbl_idx_off]
            .column_indexes
            .contains_key(&col_id)
        {
            return true;
        }
        let column = &self.pack.columns[col_off];
        let column_idx = &self.columnar_file.tables[self.tbl_idx_off].column_indexes[&col_id];
        let col_start_offset = column_idx.col_start_offset as usize;
        if self.row_idx < col_start_offset {
            return true;
        }
        column.is_null(self.row_idx - col_start_offset)
    }

    // Used for delete mark column, it must be exists all the time.
    fn is_deleted(&self) -> bool {
        let column = &self.pack.columns[2];
        column.is_deleted(self.row_idx)
    }

    fn is_user_deleted(&self) -> bool {
        let column = &self.pack.columns[2];
        column.is_user_deleted(self.row_idx)
    }

    fn column_id(&self, column_off: usize) -> i32 {
        self.read_cols[column_off].0
    }

    fn column_offset(&self, column_id: i32) -> Option<usize> {
        self.read_cols_map.get(&column_id).cloned()
    }

    fn table_id(&self) -> i64 {
        self.columnar_file.tables[self.tbl_idx_off].schema.table_id
    }
}

impl ColumnarFileReader {
    fn load_pack(&mut self) {
        let table_idx = &self.columnar_file.tables[self.tbl_idx_off];
        for (col_off, (column_id, ..)) in self.read_cols.iter().enumerate() {
            // Skip load column if it's not in the table.
            if !table_idx.column_indexes.contains_key(column_id) {
                continue;
            }
            let column_idx = &table_idx.column_indexes[column_id];
            let pack_begin_offset = if self.pack_idx == 0 {
                column_idx.col_offset
            } else {
                column_idx.end_offsets[self.pack_idx - 1]
            };
            let pack_length = column_idx.end_offsets[self.pack_idx] - pack_begin_offset;
            self.compressed_buf.resize(pack_length as usize, 0);
            self.columnar_file
                .file
                .read_at(&mut self.compressed_buf, pack_begin_offset as u64)
                .unwrap();
            let uncompressed_len = (&self.compressed_buf[..4]).get_u32_le() as usize;
            let column = &mut self.pack.columns[col_off];
            column.data.resize(uncompressed_len, 0);
            lz4::block::decompress_to_buffer(
                &self.compressed_buf[4..],
                Some(uncompressed_len as i32),
                &mut column.data,
            )
            .unwrap();
            column.reload();
        }
        self.pack_valid = true;
    }

    fn next_pack(&mut self) -> bool {
        self.pack_idx += 1;
        self.row_idx = 0;
        if self.pack_idx == self.num_packs {
            self.pack_valid = false;
            return false;
        }
        self.load_pack();
        true
    }
}

#[derive(Default)]
pub struct ColumnPack {
    fixed_size: usize,
    count: usize,
    data: Vec<u8>,
    offsets: Vec<u8>,
    null_bitmap: Bitmap,
}

impl ColumnPack {
    pub fn new(col_type: u8) -> Self {
        let mut column_pack = Self::default();
        column_pack.fixed_size = Self::get_fix_size(col_type);
        column_pack
    }

    pub fn new_with_capacity(col_type: u8, num_rows: usize) -> Self {
        let mut column_pack = Self::default();
        column_pack.fixed_size = Self::get_fix_size(col_type);

        if column_pack.fixed_size > 0 {
            column_pack.data.reserve(num_rows * column_pack.fixed_size);
        } else {
            column_pack.data.reserve(num_rows * 8);
            column_pack.offsets.reserve(num_rows * 4);
        }
        column_pack
    }

    pub fn reload(&mut self) {
        let mut end_off = self.data.len() - 4;
        self.count = (&self.data[end_off..]).get_u32_le() as usize;
        let data_len = if self.fixed_size == 0 {
            let offsets_begin = end_off - self.count * 4;
            self.offsets.truncate(0);
            self.offsets
                .extend_from_slice(&self.data[offsets_begin..end_off]);
            end_off = offsets_begin;
            (&self.offsets[self.offsets.len() - 4..]).get_u32_le() as usize
        } else {
            self.count * self.fixed_size
        };
        let bitmap_idx = data_len;
        // Load null bitmap
        if bitmap_idx < end_off {
            let pack_type = self.data[bitmap_idx];
            if pack_type == PACK_TYPE_NULL_BITMAP {
                let bitmap_begin = bitmap_idx + 1;
                let bitmap_end = bitmap_begin + (self.count + 7) / 8;
                self.null_bitmap.buf.truncate(0);
                self.null_bitmap
                    .buf
                    .extend_from_slice(&self.data[bitmap_begin..bitmap_end]);
            }
        } else {
            self.null_bitmap.buf.truncate(0);
        }

        self.data.truncate(data_len);
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn data_len(&self) -> usize {
        self.data.len() + self.offsets.len() + self.null_bitmap.buf.len() + 4
    }

    pub fn append_bytes(&mut self, val: &[u8]) {
        self.data.extend_from_slice(val);
        self.offsets
            .extend_from_slice(&(self.data.len() as u32).to_le_bytes());
        self.count += 1;
    }

    pub fn append_int(&mut self, val: i64) {
        self.data.extend_from_slice(&val.to_le_bytes());
        self.count += 1;
    }

    pub fn append_null(&mut self) {
        self.null_bitmap.append_on(self.count);
        self.append_default();
        self.count += 1;
    }

    pub fn append_deleted(&mut self, v: u8) {
        self.data.push(v);
        self.count += 1;
    }

    fn append_default(&mut self) {
        if self.fixed_size > 0 {
            self.data.resize(self.data.len() + self.fixed_size, 0);
        } else {
            self.offsets
                .extend_from_slice(&(self.data.len() as u32).to_le_bytes());
        }
    }

    pub fn prepare_compression(&mut self) {
        if !self.null_bitmap.is_empty() {
            self.null_bitmap.finish(self.count);
            self.data.push(PACK_TYPE_NULL_BITMAP);
            self.data.extend_from_slice(&self.null_bitmap.buf);
        }
        if !self.offsets.is_empty() {
            self.data.extend_from_slice(&self.offsets);
        }
        self.data
            .extend_from_slice(&(self.count as u32).to_le_bytes());
    }

    pub fn get_data(&self) -> &[u8] {
        self.data.as_slice()
    }

    pub fn from_bytes(mut data: Vec<u8>, col_type: u8) -> Self {
        let mut column_pack = Self::default();
        column_pack.count = (&data[data.len() - 4..]).get_u32_le() as usize;
        column_pack.fixed_size = Self::get_fix_size(col_type);
        let mut end_off = data.len() - 4;
        let data_len = if col_type == COLUMN_TYPE_BYTES {
            let offsets_begin = end_off - column_pack.count * 4;
            column_pack.offsets = data[offsets_begin..end_off].to_vec();
            end_off = offsets_begin;
            (&column_pack.offsets[column_pack.offsets.len() - 4..]).get_u32_le() as usize
        } else {
            column_pack.count * column_pack.fixed_size
        };
        let bitmap_idx = data_len;
        // Load null bitmap
        if bitmap_idx < end_off {
            let pack_type = data[bitmap_idx];
            if pack_type == PACK_TYPE_NULL_BITMAP {
                let bitmap_begin = bitmap_idx + 1;
                let bitmap_end = bitmap_begin + (column_pack.count + 7) / 8;
                column_pack.null_bitmap = Bitmap::from_buf(data[bitmap_begin..bitmap_end].to_vec());
            }
        }
        data.truncate(data_len);
        column_pack.data = data;
        column_pack
    }

    fn get_fix_size(col_tp: u8) -> usize {
        match col_tp {
            COLUMN_TYPE_I64 => 8,
            COLUMN_TYPE_BYTE => 1,
            _ => 0,
        }
    }

    pub fn reset(&mut self) {
        self.data.truncate(0);
        self.offsets.truncate(0);
        self.null_bitmap.buf.truncate(0);
        self.count = 0;
    }

    pub fn get_bytes(&self, idx: usize) -> &[u8] {
        let start_off = if idx == 0 {
            0
        } else {
            (&self.offsets[((idx - 1) * 4)..]).get_u32_le()
        } as usize;
        let end_off = (&self.offsets[(idx * 4)..]).get_u32_le() as usize;
        &self.data[start_off..end_off]
    }

    pub fn is_null(&self, idx: usize) -> bool {
        if self.null_bitmap.is_empty() {
            return false;
        }
        self.null_bitmap.get(idx)
    }

    pub fn is_deleted(&self, idx: usize) -> bool {
        assert_eq!(self.fixed_size, 1);
        self.data[idx] == COLUMN_TOMBSTONE_FLAG
    }

    pub fn is_user_deleted(&self, idx: usize) -> bool {
        assert_eq!(self.fixed_size, 1);
        self.data[idx] == COLUMN_DEL_FLAG
    }

    pub fn get_int(&self, idx: usize) -> i64 {
        (&self.data[idx * 8..]).get_i64_le()
    }

    pub fn seek_int(&self, val: i64) -> usize {
        let mut left = 0;
        let mut right = self.count;
        while left < right {
            let mid = (left + right) / 2;
            let mid_val = self.get_int(mid);
            if mid_val == val {
                return mid;
            }
            if mid_val < val {
                left = mid + 1;
            } else {
                right = mid;
            }
        }
        left
    }
}

#[derive(Default)]
pub struct Pack {
    pub(crate) columns: Vec<ColumnPack>,
}

pub trait ColumnarReader {
    fn rewind(&mut self);
    fn seek(&mut self, handle: i64);
    fn next(&mut self);
    fn valid(&self) -> bool;
    fn get_bytes(&self, column_off: usize) -> &[u8];
    fn get_int(&self, column_off: usize) -> i64;
    fn is_null(&self, column_off: usize) -> bool;
    fn is_deleted(&self) -> bool;
    fn is_user_deleted(&self) -> bool;
    fn column_id(&self, _column_off: usize) -> i32;
    fn table_id(&self) -> i64;
    fn column_offset(&self, column_id: i32) -> Option<usize>;
}

#[allow(dead_code)]
pub struct MergeIterator<R: ColumnarReader> {
    pub(crate) schema: Schema,
    heap: Vec<Box<R>>,
}

impl<R: ColumnarReader> MergeIterator<R> {
    pub(crate) fn new(heap: Vec<Box<R>>, schema: &Schema) -> Self {
        Self {
            schema: schema.clone(),
            heap,
        }
    }

    pub(crate) fn rewind(&mut self) {
        for reader in &mut self.heap {
            reader.rewind();
        }
        self.heap.retain(|r| r.valid());
        self.init_heap();
    }

    pub(crate) fn seek(&mut self, handle: i64) {
        for reader in &mut self.heap {
            reader.seek(handle);
        }
        self.heap.retain(|reader| reader.valid());
        self.init_heap();
    }

    fn init_heap(&mut self) {
        for i in (0..self.heap.len() / 2).rev() {
            self.down(i);
        }
    }

    fn down(&mut self, i0: usize) -> bool {
        let n = self.heap.len();
        let mut i = i0;
        loop {
            let left = 2 * i + 1;
            if left >= n {
                break;
            }
            let right = left + 1;
            let j = if right < n && self.less(right, left) {
                right
            } else {
                left
            };
            if !self.less(j, i) {
                break;
            }
            self.heap.swap(i, j);
            i = j;
        }
        i > i0
    }

    fn less(&mut self, a: usize, b: usize) -> bool {
        let a_handle = self.heap[a].get_int(0);
        let b_handle = self.heap[b].get_int(0);
        match a_handle.cmp(&b_handle) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => {
                let a_version = self.heap[a].get_int(1);
                let b_version = self.heap[b].get_int(1);
                a_version > b_version
            }
        }
    }

    pub fn next(&mut self) {
        let heap_len = self.heap.len();
        if heap_len == 0 {
            return;
        }
        let first = &mut self.heap[0];
        first.next();
        if !first.valid() {
            self.heap.swap(0, heap_len - 1);
            self.heap.pop();
            if !self.valid() {
                return;
            }
        }
        self.down(0);
    }

    pub fn valid(&self) -> bool {
        !self.heap.is_empty() && self.heap[0].valid()
    }

    pub fn get_bytes(&self, column_off: usize) -> &[u8] {
        self.heap[0].get_bytes(column_off)
    }

    pub fn get_int(&self, column_off: usize) -> i64 {
        self.heap[0].get_int(column_off)
    }

    pub fn is_null(&self, column_off: usize) -> bool {
        self.heap[0].is_null(column_off)
    }

    pub fn is_deleted(&self) -> bool {
        self.heap[0].is_deleted()
    }

    pub fn is_user_deleted(&self) -> bool {
        self.heap[0].is_user_deleted()
    }

    pub fn column_id(&self, column_off: usize) -> i32 {
        self.heap[0].column_id(column_off)
    }

    pub fn column_offset(&self, column_id: i32) -> Option<usize> {
        self.heap[0].column_offset(column_id)
    }
}

#[derive(Default)]
pub struct RowBuf {
    pub data: Vec<u8>,
    pub offsets: Vec<usize>,
    pub nulls: Vec<bool>,
}

impl RowBuf {
    pub fn append_null(&mut self) {
        self.nulls.push(true);
        self.offsets.push(self.data.len());
    }

    pub fn append_bytes(&mut self, val: &[u8]) {
        self.data.extend_from_slice(val);
        self.offsets.push(self.data.len());
        self.nulls.push(false);
    }

    pub fn append_int(&mut self, val: i64) {
        self.data.extend_from_slice(&val.to_le_bytes());
        self.offsets.push(self.data.len());
        self.nulls.push(false);
    }

    pub fn append_deleted(&mut self, v: u8) {
        self.data.push(v);
        self.offsets.push(self.data.len());
        self.nulls.push(false);
    }

    pub fn get_bytes(&self, col_off: usize) -> &[u8] {
        let start_off = if col_off == 0 {
            0
        } else {
            self.offsets[col_off - 1]
        };
        let end_off = self.offsets[col_off];
        &self.data[start_off..end_off]
    }

    pub fn get_int(&self, col_off: usize) -> i64 {
        let start_off = if col_off == 0 {
            0
        } else {
            self.offsets[col_off - 1]
        };
        (&self.data[start_off..]).get_i64_le()
    }

    pub fn is_null(&self, col_off: usize) -> bool {
        self.nulls[col_off]
    }

    pub fn is_deleted(&self) -> bool {
        let start_off = self.offsets[COL_ID_OFFSET - 1] - 1;
        self.data[start_off] == COLUMN_TOMBSTONE_FLAG
    }

    pub fn is_user_deleted(&self) -> bool {
        let start_off = self.offsets[COL_ID_OFFSET - 1] - 1;
        self.data[start_off] == COLUMN_DEL_FLAG
    }

    fn reset(&mut self) {
        self.data.truncate(0);
        self.offsets.truncate(0);
        self.nulls.truncate(0);
    }

    pub fn is_valid(&self) -> bool {
        !self.data.is_empty()
    }
}

pub struct MemReader {
    schema: Schema,
    decoder: RowDecoder,
    skl: Box<dyn Iterator>,
    row_buf: RowBuf,
}

impl MemReader {
    pub(crate) fn new(schema: Schema, skl: Box<dyn Iterator>) -> Self {
        Self {
            schema,
            decoder: RowDecoder::default(),
            skl,
            row_buf: RowBuf::default(),
        }
    }

    fn update_row_buf(&mut self) {
        if !self.skl.valid() {
            return;
        }
        if let Some((table_id, handle)) = self.decoder.parse_row_key(self.skl.key().as_bytes()) {
            if table_id != self.schema.table_id {
                return;
            }
            let val = self.skl.value();
            let value = val.get_value();
            if value.is_empty() {
                self.row_buf.append_int(handle);
                self.row_buf.append_int(val.version as i64);
                self.row_buf.append_deleted(COLUMN_DEL_FLAG);
                for offset in 0..self.schema.columns.iter().len() {
                    if offset < COL_ID_OFFSET {
                        continue;
                    }
                    self.row_buf.append_null();
                }
                return;
            }
            self.decoder.decode_row_to_row_buf(
                &self.schema,
                &mut self.row_buf,
                handle,
                COLUMN_NORMAL_FLAG,
                val.version,
                value,
            );
        }
        return;
    }
}

impl ColumnarReader for MemReader {
    fn rewind(&mut self) {
        self.skl.rewind();
        self.seek(i64::MIN);
        self.update_row_buf();
    }

    fn seek(&mut self, handle: i64) {
        self.row_buf.reset();
        let row_key = self.decoder.encode_row_key(self.schema.table_id, handle);
        self.skl.seek(InnerKey::from_inner_buf(&row_key));
        self.update_row_buf();
    }

    fn next(&mut self) {
        self.row_buf.reset();
        self.skl.next();
        self.update_row_buf();
    }

    fn valid(&self) -> bool {
        self.row_buf.is_valid()
    }

    fn get_bytes(&self, column_off: usize) -> &[u8] {
        self.row_buf.get_bytes(column_off)
    }

    fn get_int(&self, column_off: usize) -> i64 {
        self.row_buf.get_int(column_off)
    }

    fn is_null(&self, column_off: usize) -> bool {
        self.row_buf.is_null(column_off)
    }

    fn is_deleted(&self) -> bool {
        self.row_buf.is_deleted()
    }

    fn is_user_deleted(&self) -> bool {
        self.row_buf.is_user_deleted()
    }

    fn column_id(&self, _column_off: usize) -> i32 {
        unimplemented!()
    }

    fn table_id(&self) -> i64 {
        unimplemented!()
    }

    fn column_offset(&self, _column_id: i32) -> Option<usize> {
        unimplemented!()
    }
}

pub struct UnionIterator {
    mem_iter: MergeIterator<MemReader>,
    file_iter: MergeIterator<ColumnarFileReader>,
    mem_valid: bool,
    file_valid: bool,
    file_is_smaller: bool,
    current_handle: i64,
    pub lower_handle: Option<i64>,
    pub upper_handle: Option<i64>,
}

impl UnionIterator {
    pub fn new(
        mem_readers: Vec<Box<MemReader>>,
        file_readers: Vec<Box<ColumnarFileReader>>,
        schema: &Schema,
        lower_handle: Option<i64>,
        upper_handle: Option<i64>,
    ) -> Self {
        let mem_iter = MergeIterator::new(mem_readers, schema);
        let file_iter = MergeIterator::new(file_readers, schema);
        Self {
            mem_iter,
            file_iter,
            mem_valid: false,
            file_valid: false,
            file_is_smaller: false,
            current_handle: 0,
            lower_handle,
            upper_handle,
        }
    }

    pub fn current_handle(&self) -> i64 {
        self.current_handle
    }

    pub fn rewind(&mut self) {
        self.mem_iter.rewind();
        self.mem_valid = self.mem_iter.valid();
        self.file_iter.rewind();
        self.file_valid = self.file_iter.valid();
        self.update_order();
    }

    fn update_order(&mut self) {
        self.file_is_smaller = if self.mem_valid && self.file_valid {
            let file_handle = self.file_iter.get_int(0);
            let mem_handle = self.mem_iter.get_int(0);
            self.current_handle = min(file_handle, mem_handle);
            match file_handle.cmp(&mem_handle) {
                Ordering::Less => true,
                Ordering::Equal => {
                    let file_version = self.file_iter.get_int(1) as u64;
                    let mem_version = self.mem_iter.get_int(1) as u64;
                    file_version > mem_version
                }
                Ordering::Greater => false,
            }
        } else {
            if self.file_valid {
                self.current_handle = self.file_iter.get_int(0);
            } else if self.mem_valid {
                self.current_handle = self.mem_iter.get_int(0);
            }
            self.file_valid
        }
    }

    pub fn seek(&mut self, handle: i64) {
        self.mem_iter.seek(handle);
        self.mem_valid = self.mem_iter.valid();
        self.file_iter.seek(handle);
        self.file_valid = self.file_iter.valid();
        self.update_order();
    }

    pub fn next(&mut self) {
        if self.file_is_smaller {
            self.file_iter.next();
            self.file_valid = self.file_iter.valid();
        } else if self.mem_valid {
            self.mem_iter.next();
            self.mem_valid = self.mem_iter.valid();
        }
        self.update_order();
    }

    pub fn valid(&self) -> bool {
        if self.mem_valid || self.file_valid {
            self.upper_handle
                .map(|uh| uh > self.current_handle)
                .unwrap_or(true)
        } else {
            false
        }
    }

    pub fn get_bytes(&self, column_off: usize) -> &[u8] {
        if self.file_is_smaller {
            self.file_iter.get_bytes(column_off)
        } else {
            self.mem_iter.get_bytes(column_off)
        }
    }

    pub fn get_int(&self, column_off: usize) -> i64 {
        if self.file_is_smaller {
            self.file_iter.get_int(column_off)
        } else {
            self.mem_iter.get_int(column_off)
        }
    }

    pub fn is_deleted(&self) -> bool {
        if self.file_is_smaller {
            self.file_iter.is_deleted()
        } else {
            self.mem_iter.is_deleted()
        }
    }

    pub fn is_user_deleted(&self) -> bool {
        if self.file_is_smaller {
            self.file_iter.is_user_deleted()
        } else {
            self.mem_iter.is_user_deleted()
        }
    }

    pub fn is_null(&self, column_off: usize) -> bool {
        if self.file_is_smaller {
            self.file_iter.is_null(column_off)
        } else {
            self.mem_iter.is_null(column_off)
        }
    }
}
