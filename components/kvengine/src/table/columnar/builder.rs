// Copyright 2023 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashMap, iter::Iterator as StdIterator, sync::Arc};

use async_trait::async_trait;
use bytes::{BufMut, Bytes};
use tidb_query_datatype::codec::{datum, Datum};

use super::columnar::{COLUMN_TYPE_BIT, COLUMN_TYPE_I64};
use crate::table::{
    add_property,
    columnar::{
        columnar::{ColumnPack, ColumnarFileReader, MergeIterator, Schema, COLUMN_TYPE_BYTES},
        row_decoder::RowDecoder,
    },
    memtable,
    sstable::{PROP_KEY_BIGGEST, PROP_KEY_SMALLEST},
};
pub(crate) const PACK_ENTRIES: usize = 8192;

pub(crate) const PACK_TYPE_NULL_BITMAP: u8 = 1;
pub(crate) const PACK_TYPE_DELETED_BITMAP: u8 = 2;

pub(crate) const COLUMNAR_MAGIC_NUMBER: u32 = 3586448031;

pub const NO_COMPRESSION: u8 = 0;
pub const LZ4_COMPRESSION: u8 = 1;

// skip system tables for creating columnar file.
pub const MIN_COLUMNAR_TABLE_ID: i64 = 80;
pub const MAX_COLUMNAR_TABLE_ID: i64 = i32::MAX as i64;

#[async_trait]
pub trait SchemaLoader: Send + Sync {
    async fn sync_schema_async(&self, keyspace_id: u32) -> Result<i64, String>;
    fn sync_schema(&self, keyspace_id: u32) -> Result<i64, String>;
    fn get_newest_schemas(&self, keyspace_id: u32) -> Result<Vec<Schema>, String>;
    fn schema_exists(&self, keyspace_id: u32, table_id: i64) -> bool;
    fn get_schema(&self, keyspace_id: u32, table_id: i64) -> Option<Schema>;
    fn schema_version_synced(&self, keyspace_id: u32, schema_ver: i64) -> bool;
    fn get_runtime(&self) -> Arc<tokio::runtime::Runtime>;
    fn set_store_id(&self, _store_id: u64) {}
    fn get_store_id(&self) -> u64 {
        0
    }
}

#[derive(Debug, Serialize, Deserialize, Clone, Copy, PartialEq)]
#[serde(default)]
#[serde(rename_all = "kebab-case")]
pub struct ColumnarTableBuildOptions {
    pub compression_type: u8,
    pub max_columnar_table_size: usize,
}

impl Default for ColumnarTableBuildOptions {
    fn default() -> Self {
        Self {
            compression_type: NO_COMPRESSION,
            max_columnar_table_size: 16 * 1024 * 1024,
        }
    }
}

pub struct ColumnarTableBuilder {
    pub keyspace_id: u32,
    pub file_id: u64,
    pub current_builder: TableDataBuilder,
    builders: Vec<TableDataBuilder>,
    pub(crate) row_decoder: RowDecoder,
    schema_loader: Option<Arc<dyn SchemaLoader>>,
    pub schemas: HashMap<i64, Schema>,
    pub table_first_handle: Option<i64>,
    pub smallest_key: Vec<u8>,
    pub biggest_key: Vec<u8>,
}

impl ColumnarTableBuilder {
    pub fn new(keyspace_id: u32, file_id: u64, schema_loader: Arc<dyn SchemaLoader>) -> Self {
        Self {
            keyspace_id,
            file_id,
            current_builder: TableDataBuilder::default(),
            builders: vec![],
            row_decoder: RowDecoder {},
            schema_loader: Some(schema_loader),
            schemas: HashMap::new(),
            table_first_handle: None,
            smallest_key: vec![],
            biggest_key: vec![],
        }
    }

    pub fn new_for_compaction(keyspace_id: u32, file_id: u64, schemas: &[Schema]) -> Self {
        let schemas = schemas
            .into_iter()
            .map(|s| (s.table_id, s.clone()))
            .collect::<HashMap<i64, Schema>>();
        Self {
            keyspace_id,
            file_id,
            current_builder: TableDataBuilder::default(),
            builders: vec![],
            row_decoder: RowDecoder {},
            schema_loader: None,
            schemas,
            table_first_handle: None,
            smallest_key: vec![],
            biggest_key: vec![],
        }
    }

    pub fn estimated_size(&mut self) -> usize {
        self.builders
            .iter()
            .map(|tb| {
                tb.columns
                    .iter()
                    .map(|cb| cb.estimated_size())
                    .sum::<usize>()
            })
            .sum::<usize>()
    }

    pub fn mut_current_builder(&mut self) -> &mut TableDataBuilder {
        &mut self.current_builder
    }

    pub fn get_schema(&self, table_id: i64) -> Option<Schema> {
        if self.schema_loader.is_none() {
            self.schemas.get(&table_id).cloned()
        } else {
            self.schema_loader
                .as_ref()
                .unwrap()
                .get_schema(self.keyspace_id, table_id)
        }
    }

    pub fn need_change_table(&self, table_id: i64) -> bool {
        self.current_builder.schema.table_id != table_id
    }

    pub fn build_from_mem_table(&mut self, mem_table: &memtable::skl_ext::SkipListExt) {
        let mut it = mem_table.new_iterator(false);
        it.rewind();
        while it.valid() {
            let key = it.key();
            let value = it.value();
            let row_key = self.row_decoder.parse_row_key(key.as_ref());
            if row_key.is_none() {
                it.next();
                continue;
            }
            let (table_id, handle) = row_key.unwrap();
            if table_id <= MIN_COLUMNAR_TABLE_ID || table_id > MAX_COLUMNAR_TABLE_ID {
                it.next();
                continue;
            }

            // Schema already synced after the builder created. Check schema from cache.
            if !self
                .schema_loader
                .as_ref()
                .unwrap()
                .schema_exists(self.keyspace_id, table_id)
            {
                it.next();
                continue;
            }

            if self.current_builder.schema.table_id != table_id {
                self.table_first_handle = Some(handle);
                let schema = self
                    .schema_loader
                    .as_ref()
                    .unwrap()
                    .get_schema(self.keyspace_id, table_id);
                self.change_table(table_id, schema);
            }
            self.update_handle(handle);

            // Tombstone key, set deleted flag.
            if value.is_deleted() {
                self.current_builder.columns[0].append_int(handle);
                self.current_builder.columns[1].append_int(value.version as i64);
                self.current_builder.columns[2].append_deleted(true);
                for (offset, (_, col_tp, _)) in self
                    .current_builder
                    .schema
                    .columns
                    .iter()
                    .cloned()
                    .enumerate()
                {
                    // TODO: need check if the schema is updated.
                    if offset <= 2 {
                        continue;
                    }
                    match col_tp {
                        COLUMN_TYPE_BYTES => {
                            self.current_builder.columns[offset].append_null();
                        }
                        _ => {
                            self.current_builder.columns[offset].append_int(0);
                        }
                    }
                }
                it.next();
                continue;
            }

            let val = value.get_value();
            if val.is_empty() || (val.len() == 1 && val[0] == datum::NIL_FLAG) {
                it.next();
                continue;
            }

            // Try to decode row in dry-run mode to check if schema is outdated.
            let schema_ok = self.row_decoder.decode_row(
                &mut self.current_builder,
                handle,
                value.version,
                val,
                true,
            );
            if !schema_ok {
                let old_col_ids = self
                    .schema_loader
                    .as_ref()
                    .unwrap()
                    .get_schema(self.keyspace_id, table_id)
                    .map(|s| s.columns.iter().map(|c| c.0).collect::<Vec<_>>())
                    .unwrap_or_default();
                if let Err(e) = self.refresh_schema(table_id) {
                    warn!("build_from_mem_table, refresh schema failed"; "err" => ?e);
                    it.next();
                    continue;
                }
                self.row_decoder.decode_row(
                    &mut self.current_builder,
                    handle,
                    value.version,
                    val,
                    false,
                );
                let new_col_ids = self
                    .schema_loader
                    .as_ref()
                    .unwrap()
                    .get_schema(self.keyspace_id, table_id)
                    .map(|s| s.columns.iter().map(|c| c.0).collect::<Vec<_>>())
                    .unwrap_or_default();
                let added_col_ids = new_col_ids
                    .into_iter()
                    .filter(|c| !old_col_ids.contains(c))
                    .collect::<Vec<_>>();
                for col in added_col_ids {
                    for col_builder in &mut self.current_builder.columns {
                        if col_builder.column_id == col {
                            col_builder.set_start_offset(self.table_first_handle.unwrap() as usize);
                        }
                    }
                }
            } else {
                self.row_decoder.decode_row(
                    &mut self.current_builder,
                    handle,
                    value.version,
                    val,
                    false,
                );
            }
            it.next();
        }
    }

    pub fn update_handle(&mut self, handle: i64) {
        self.current_builder.max_handle = handle;
        if self.current_builder.columns[0].pack.count() % PACK_ENTRIES == 0 {
            self.current_builder.pack_handles.push(handle);
        }
    }

    pub fn build_from_merge_iterator(&mut self, iter: &mut MergeIterator<ColumnarFileReader>) {
        iter.rewind();
        while iter.valid() {
            if self.current_builder.schema.table_id != iter.schema.table_id {
                self.change_table(iter.schema.table_id, Some(iter.schema.clone()));
            }
            self.update_handle(iter.get_int(0));
            for (i, column) in self.current_builder.columns.iter_mut().enumerate() {
                if column.column_type == COLUMN_TYPE_BYTES {
                    column.append_bytes(iter.get_bytes(i));
                } else if column.column_type == COLUMN_TYPE_BIT {
                    column.append_deleted(iter.is_deleted());
                } else {
                    column.append_int(iter.get_int(i));
                }
            }
            iter.next();
        }
    }

    pub fn change_table(&mut self, table_id: i64, schema: Option<Schema>) {
        let schema = schema.unwrap_or_else(|| {
            info!("change_table, schema is none, sync schema");
            self.schema_loader
                .as_ref()
                .unwrap()
                .sync_schema(self.keyspace_id)
                .unwrap();
            self.schema_loader
                .as_ref()
                .unwrap()
                .get_schema(self.keyspace_id, table_id)
                .unwrap()
        });
        if self.current_builder.schema.table_id != 0 {
            self.current_builder.finish();
            self.builders
                .push(std::mem::take(&mut self.current_builder));
        }
        self.current_builder = TableDataBuilder::new(schema);
    }

    fn refresh_schema(&mut self, table_id: i64) -> Result<(), String> {
        info!(
            "refresh outdated schema";
            "keyspace" => self.keyspace_id,
            "table_id" => table_id,
        );
        self.schema_loader
            .as_ref()
            .unwrap()
            .sync_schema(self.keyspace_id)?;
        let schema = self
            .schema_loader
            .as_ref()
            .unwrap()
            .get_schema(self.keyspace_id, table_id)
            .ok_or_else(|| format!("schema not found for table {}", table_id))?;
        self.current_builder.finish();
        self.builders
            .push(std::mem::take(&mut self.current_builder));
        self.current_builder = TableDataBuilder::new(schema);
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.current_builder.schema.table_id == 0 && self.builders.is_empty()
    }

    pub fn reset(&mut self, file_id: u64) {
        self.current_builder = TableDataBuilder::default();
        self.builders.clear();
        self.current_builder = TableDataBuilder::default();
        self.table_first_handle = None;
        self.smallest_key.clear();
        self.biggest_key.clear();
        self.file_id = file_id;
    }

    pub fn finish(&mut self) -> Bytes {
        self.builders
            .push(std::mem::take(&mut self.current_builder));
        let first_builder = self.builders.first().unwrap();
        let smallest_table = first_builder.schema.table_id;
        let smallest_handle = first_builder.pack_handles.first().cloned().unwrap();
        let mut property_buf = vec![];
        let smallest_key = self
            .row_decoder
            .encode_row_key(smallest_table, smallest_handle);
        add_property(
            &mut property_buf,
            PROP_KEY_SMALLEST.as_bytes(),
            &smallest_key,
        );
        self.smallest_key = smallest_key;
        let last_builder = self.builders.last().unwrap();
        let biggest_table = last_builder.schema.table_id;
        let biggest_handle = last_builder.max_handle;
        let biggest_key = self
            .row_decoder
            .encode_row_key(biggest_table, biggest_handle);
        add_property(&mut property_buf, PROP_KEY_BIGGEST.as_bytes(), &biggest_key);
        self.biggest_key = biggest_key;
        let mut size = 12; // magic_number + index_length + property_length;
        size += property_buf.len();
        for builder in &mut self.builders {
            size += 4; // table_index_length
            size += builder.finish(); // table_index + table_data
        }
        let mut buf = Vec::with_capacity(size);
        let mut index_buf = vec![];
        for builder in &mut self.builders {
            let table_idx = builder.write_to(&mut buf);
            index_buf.put_u32_le(table_idx.len() as u32);
            index_buf.extend_from_slice(table_idx.as_slice());
        }
        buf.extend_from_slice(index_buf.as_slice());
        buf.extend_from_slice(property_buf.as_slice());
        buf.put_u32_le(index_buf.len() as u32);
        buf.put_u32_le(property_buf.len() as u32);
        buf.put_u32_le(COLUMNAR_MAGIC_NUMBER);
        debug_assert_eq!(buf.len(), size);
        buf.into()
    }
}

#[derive(Default)]
pub struct TableDataBuilder {
    pub schema: Schema,
    pub columns: Vec<ColumnDataBuilder>,
    pub pack_handles: Vec<i64>,
    pub max_handle: i64,
}

impl TableDataBuilder {
    fn new(schema: Schema) -> Self {
        let mut columns = vec![];
        for &(col_id, col_type, _) in &schema.columns {
            columns.push(ColumnDataBuilder::new(col_id, col_type));
        }
        Self {
            schema,
            columns,
            pack_handles: vec![],
            max_handle: 0,
        }
    }

    fn finish(&mut self) -> usize {
        let mut size = 8; // table id
        size += 4; // keyspace_id
        size += 4; // pack_handles_length
        size += 8 * self.pack_handles.len();
        size += 8; // max_handle
        for col in &mut self.columns {
            size += 4; // column_idx_length
            size += col.finish();
        }
        size
    }

    fn write_to(&self, buf: &mut Vec<u8>) -> Vec<u8> {
        let mut table_idx = vec![];
        table_idx.put_u32_le(self.schema.keyspace_id);
        table_idx.put_i64_le(self.schema.table_id);
        table_idx.put_u32_le(self.pack_handles.len() as u32 * 8 + 8);
        for handle in &self.pack_handles {
            table_idx.put_i64_le(*handle);
        }
        table_idx.put_i64_le(self.max_handle);
        for col in &self.columns {
            let col_idx = col.write_to(buf);
            table_idx.put_u32_le(col_idx.len() as u32);
            table_idx.extend_from_slice(col_idx.as_slice());
        }
        table_idx
    }
}

#[derive(Default)]
pub struct ColumnDataBuilder {
    column_id: i32,
    column_type: u8,
    pack: ColumnPack,
    start_offset: usize, // This column is added by ddl at handle offset.
    total_count: usize,
    _compression_type: u8,
    compression_buf: Vec<u8>,
    compressed_packs: Vec<Vec<u8>>,
}

impl ColumnDataBuilder {
    fn new(column_id: i32, column_type: u8) -> Self {
        Self {
            column_id,
            column_type,
            pack: ColumnPack::new(column_type),
            start_offset: 0,
            total_count: 0,
            _compression_type: 0,
            compression_buf: vec![],
            compressed_packs: vec![],
        }
    }

    pub fn set_start_offset(&mut self, offset: usize) {
        self.start_offset = offset;
    }

    pub fn append_bytes(&mut self, val: &[u8]) {
        self.maybe_switch_pack();
        self.pack.append_bytes(val);
    }

    pub fn append_int(&mut self, val: i64) {
        self.maybe_switch_pack();
        self.pack.append_int(val);
    }

    pub fn append_null(&mut self) {
        self.maybe_switch_pack();
        self.pack.append_null();
    }

    pub fn append_deleted(&mut self, v: bool) {
        self.maybe_switch_pack();
        self.pack.append_deleted(v);
    }

    pub fn append_default(&mut self, default_value: &Datum) {
        self.maybe_switch_pack();
        match self.column_type {
            COLUMN_TYPE_BYTES => {
                if default_value.is_null() {
                    self.append_null();
                } else {
                    self.append_bytes(default_value.as_string().unwrap().unwrap().as_ref());
                }
            }
            COLUMN_TYPE_I64 => {
                if default_value.is_null() {
                    self.append_int(0);
                } else {
                    self.append_int(default_value.as_int().unwrap().unwrap() as i64);
                }
            }
            // COLUMN_TYPE_F32 => {
            //     if default_value.is_null() {
            //         self.append_int(0);
            //     } else {
            //         self.append_int(default_value.into_f64(&mut
            // EvalContext::default()).unwrap());     }
            // }
            // COLUMN_TYPE_DECIMAL => {
            //     if default_value.is_null() {
            //         self.append_int(0);
            //     } else {
            //         self.append_int(default_value.as_f64(&mut EvalContext::default()).unwrap() as
            // i64);     }
            // }
            // TODO: add other data types.
            _ => {}
        }
    }

    fn maybe_switch_pack(&mut self) {
        if self.pack.count() % PACK_ENTRIES == 0 {
            self.finish_pack();
        }
    }

    fn finish_pack(&mut self) {
        if self.pack.count() > 0 {
            self.total_count += self.pack.count();
            let bound = lz4::block::compress_bound(self.pack.data_len()).unwrap();
            if bound > self.compression_buf.len() {
                self.compression_buf.resize(bound, 0);
            }
            self.pack.prepare_compression();
            let compressed_size = lz4::block::compress_to_buffer(
                self.pack.get_data(),
                None,
                false,
                &mut self.compression_buf,
            )
            .unwrap();
            let mut compressed_data = Vec::with_capacity(4 + compressed_size);
            compressed_data.extend_from_slice(&(self.pack.get_data().len() as u32).to_le_bytes());
            compressed_data.extend_from_slice(&self.compression_buf[..compressed_size]);
            self.compressed_packs.push(compressed_data);
            self.pack.reset();
        }
    }

    pub fn write_to(&self, data_buf: &mut Vec<u8>) -> Vec<u8> {
        let mut idx_buf = vec![];
        idx_buf.put_i32_le(self.column_id);
        idx_buf.push(self.column_type);
        idx_buf.put_u32_le(self.start_offset as u32); // start row offset idx.
        idx_buf.put_u32_le(self.total_count as u32); // number of rows.
        idx_buf.put_u32_le(data_buf.len() as u32);
        for pack in &self.compressed_packs {
            data_buf.extend_from_slice(pack.as_slice());
            idx_buf.put_u32_le(data_buf.len() as u32);
        }
        idx_buf
    }

    pub fn finish(&mut self) -> usize {
        let mut idx_size = 4 + 1 + 4 + 4 + 4; // col_id + col_type + total_count + col_offset + col_start_offset
        let mut data_size = 0;
        self.finish_pack();
        info!(
            "finish column data pack, total {} packs in col {}",
            self.compressed_packs.len(),
            self.column_id
        );
        for pack in &self.compressed_packs {
            data_size += pack.len();
            idx_size += 4;
        }
        data_size + idx_size
    }

    pub fn estimated_size(&self) -> usize {
        self.pack.data_len()
    }
}

#[derive(Default)]
pub struct Bitmap {
    pub(crate) buf: Vec<u8>,
}

impl Bitmap {
    pub fn from_buf(buf: Vec<u8>) -> Self {
        Self { buf }
    }

    pub fn get(&self, idx: usize) -> bool {
        // The buf is increased in lazy, so we need to check the length.
        // If the idx is out of the buf length, it means there is no bit set, return
        // false.
        if idx >= self.buf.len() * 8 {
            return false;
        }
        self.buf[idx / 8] & (1 << (idx % 8)) != 0
    }

    pub fn append_on(&mut self, idx: usize) {
        if idx >= self.buf.len() * 8 {
            self.buf.resize(idx / 8 + 1, 0);
        }
        self.buf[idx / 8] |= 1 << (idx % 8);
    }

    pub fn finish(&mut self, length: usize) {
        self.buf.resize((length - 1) / 8 + 1, 0);
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }
}
