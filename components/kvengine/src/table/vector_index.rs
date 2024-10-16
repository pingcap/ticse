// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, ops::Deref, sync::Arc};

use api_version::ApiV2;
use bytes::{Buf, BufMut, Bytes};
use tidb_query_datatype::codec::table::{encode_common_handle_for_test, encode_row_key};
use usearch::IndexOptions;

use crate::{
    table,
    table::{
        columnar::Block, file::File, search, Error, Error::Other, InnerKey,
        Iterator as TableIterator, Result, Value,
    },
};

const MAGIC_NUMBER: u32 = 0x19504cf0;
const FORMAT_VERSION: u32 = 1;
const CONNECTIVITY: usize = 16;
const EXPANSION_ADD: usize = 128;
const EXPANSION_SEARCH: usize = 64;

const QUANTIZATION: usearch::ScalarKind = usearch::ScalarKind::F32;

#[derive(Default, Clone)]
pub struct VectorIndexes {
    indexes: Vec<VectorIndex>,
}

impl VectorIndexes {
    pub(crate) fn is_empty(&self) -> bool {
        self.indexes.is_empty()
    }

    pub(crate) fn get_all(&self) -> &[VectorIndex] {
        &self.indexes
    }

    pub fn add_index_file(&mut self, vec_idx_file: VectorIndexFile) {
        for index in &mut self.indexes {
            if index.table_id == vec_idx_file.table_id()
                && index.index_id == vec_idx_file.index_id()
                && index.col_id == vec_idx_file.column_id()
            {
                index.files.push(vec_idx_file);
                return;
            }
        }
        let mut index = VectorIndex::new(
            vec_idx_file.table_id(),
            vec_idx_file.index_id(),
            vec_idx_file.column_id(),
        );
        index.files.push(vec_idx_file);
        self.indexes.push(index);
    }

    pub fn remove_index_file(
        &mut self,
        table_id: i64,
        index_id: i64,
        col_id: i64,
        remove_file_ids: &[u64],
    ) {
        for index in &mut self.indexes {
            if index.table_id == table_id && index.index_id == index_id && index.col_id == col_id {
                index
                    .files
                    .retain(|f| !remove_file_ids.contains(&f.file_id()));
                break;
            }
        }
        self.indexes.retain(|index| !index.files.is_empty());
    }

    pub fn get(&self, table_id: i64, index_id: i64, col_id: i64) -> Option<VectorIndex> {
        for index in &self.indexes {
            if index.table_id == table_id && index.index_id == index_id && index.col_id == col_id {
                return Some(index.clone());
            }
        }
        None
    }

    pub fn sort(&mut self) {
        for index in &mut self.indexes {
            index.sort();
        }
    }
}

#[derive(Clone)]
pub struct VectorIndex {
    pub table_id: i64,
    pub index_id: i64,
    pub col_id: i64,
    pub(crate) files: Vec<VectorIndexFile>,
}

impl VectorIndex {
    pub(crate) fn new(table_id: i64, index_id: i64, col_id: i64) -> VectorIndex {
        VectorIndex {
            table_id,
            index_id,
            col_id,
            files: vec![],
        }
    }

    pub(crate) fn sort(&mut self) {
        self.files
            .sort_by(|a, b| b.snap_version().cmp(&a.snap_version()));
    }

    pub fn snap_version(&self) -> u64 {
        self.files[0].snap_version()
    }

    pub fn search(&self, target: &[f32], count: usize, start_ts: u64) -> Result<Vec<VectorItem>> {
        let mut results = vec![];
        let mut handles_dedup = HashSet::new();
        for file in &self.files {
            let items = file.search(target, count, start_ts)?;
            for item in items {
                if handles_dedup.contains(&item.handle) {
                    continue;
                }
                handles_dedup.insert(item.handle.clone());
                results.push(item);
            }
        }
        Ok(results)
    }
}

// index file format:
//   index | versions | handles | props | footer
#[derive(Debug)]
#[repr(C)]
pub struct VectorIndexFileFooter {
    index_size: u32,
    props_size: u32,
    format_ver: u32,
    magic_number: u32,
}

impl Default for VectorIndexFileFooter {
    fn default() -> Self {
        VectorIndexFileFooter {
            index_size: 0,
            props_size: 0,
            format_ver: FORMAT_VERSION,
            magic_number: MAGIC_NUMBER,
        }
    }
}

impl VectorIndexFileFooter {
    fn unmarshal(&mut self, mut data: &[u8]) {
        self.index_size = data.get_u32_le();
        self.props_size = data.get_u32_le();
        self.format_ver = data.get_u32_le();
        self.magic_number = data.get_u32_le();
    }

    fn marshal(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(Self::size());
        buf.put_u32_le(self.index_size);
        buf.put_u32_le(self.props_size);
        buf.put_u32_le(self.format_ver);
        buf.put_u32_le(MAGIC_NUMBER);
        buf
    }

    fn size() -> usize {
        std::mem::size_of::<VectorIndexFileFooter>()
    }
}

#[derive(Clone)]
pub struct VectorIndexFile {
    core: Arc<VectorIndexFileCore>,
}

impl VectorIndexFile {
    pub fn file_id(&self) -> u64 {
        self.core.file.id()
    }

    pub fn file_size(&self) -> u64 {
        self.core.file.size()
    }

    pub fn snap_version(&self) -> u64 {
        self.core.snap_version
    }

    pub fn table_id(&self) -> i64 {
        self.core.table_id
    }

    pub fn index_id(&self) -> i64 {
        self.core.index_id as i64
    }

    pub fn column_id(&self) -> i64 {
        self.core.column_id as i64
    }

    pub fn smallest(&self) -> &[u8] {
        self.core.smallest.chunk()
    }

    pub fn biggest(&self) -> &[u8] {
        self.core.biggest.chunk()
    }
}

impl Deref for VectorIndexFile {
    type Target = VectorIndexFileCore;

    fn deref(&self) -> &Self::Target {
        &self.core
    }
}

pub struct VectorIndexFileCore {
    file: Arc<dyn File>,
    snap_version: u64,
    table_id: i64,
    index_id: i32,
    column_id: i32,
    is_common_handle: bool,
    smallest: Bytes,
    biggest: Bytes,
    handles: Bytes,
    handle_offsets: Bytes,
    versions: Bytes,
    index: usearch::Index,
}

unsafe impl Send for VectorIndexFileCore {}
unsafe impl Sync for VectorIndexFileCore {}

impl VectorIndexFile {
    pub fn new(file: Arc<dyn File>) -> Result<Self> {
        let mut footer = VectorIndexFileFooter::default();
        let footer_size = std::mem::size_of::<VectorIndexFileFooter>();
        let footer_data = file.read(file.size() - footer_size as u64, footer_size)?;
        footer.unmarshal(&footer_data);
        if footer.magic_number != MAGIC_NUMBER {
            return Err(Error::InvalidMagicNumber);
        }
        if footer.format_ver != FORMAT_VERSION {
            return Err(Other(format!(
                "unsupported format version: {}",
                footer.format_ver
            )));
        }
        let prop_size = footer.props_size as usize;
        let prop_offset = file.size() - footer_size as u64 - prop_size as u64;
        let prop_data = file.read(prop_offset, prop_size)?;
        let mut prop_data_buf = prop_data.chunk();
        let mut snap_version = 0;
        let mut table_id = 0;
        let mut index_id = 0;
        let mut column_id = 0;
        let mut metric_repr = 0;
        let mut is_common_handle = false;
        let mut smallest = vec![];
        let mut biggest = vec![];
        while prop_data_buf.len() > 2 {
            let prop_key_len = prop_data_buf.get_u16_le();
            if prop_key_len == 0 {
                break;
            }
            let prop_key = &prop_data_buf[..prop_key_len as usize];
            prop_data_buf.advance(prop_key_len as usize);
            let prop_val_len = prop_data_buf.get_u32_le();
            let mut prop_value = &prop_data_buf[..prop_val_len as usize];
            prop_data_buf.advance(prop_val_len as usize);
            if prop_key == PROP_SMALLEST.as_bytes() {
                smallest = prop_value.to_vec();
            } else if prop_key == PROP_BIGGEST.as_bytes() {
                biggest = prop_value.to_vec();
            } else if prop_key == PROP_TABLE_ID.as_bytes() {
                table_id = prop_value.get_i64_le();
            } else if prop_key == PROP_INDEX_ID.as_bytes() {
                index_id = prop_value.get_i32_le();
            } else if prop_key == PROP_COLUMN_ID.as_bytes() {
                column_id = prop_value.get_i32_le();
            } else if prop_key == PROP_IS_COMMON_HANDLE.as_bytes() {
                is_common_handle = prop_value.get_u8() == 1;
            } else if prop_key == PROP_METRIC_REPR.as_bytes() {
                metric_repr = prop_value.get_i32_le();
            } else if prop_key == PROP_SNAP_VERSION.as_bytes() {
                snap_version = prop_value.get_u64_le();
            }
        }
        let index_data = file.read(0, footer.index_size as usize)?;
        let mut opts = new_index_opts();
        opts.metric.repr = metric_repr;
        let index = usearch::Index::new(&opts).unwrap();
        index.load_from_buffer(&index_data).unwrap();
        let versions_offset = index_data.len() as u64;
        let version_length = index.size() * 8;
        let versions = file.read(versions_offset, version_length)?;
        let file_offset = versions_offset + version_length as u64;
        let (handles, handle_offsets) = if is_common_handle {
            let handle_offsets_length = (index.size() + 1) * 4;
            let handle_offsets = file.read(file_offset, handle_offsets_length)?;
            let handle_data_offset = file_offset + handle_offsets_length as u64;
            let handle_data_length =
                (&handle_offsets[handle_offsets.len() - 4..]).get_u32_le() as usize;
            let common_handles = file.read(handle_data_offset, handle_data_length)?;
            (common_handles, handle_offsets)
        } else {
            let handles_length = index.size() * 8;
            let int_handles = file.read(file_offset, handles_length)?;
            (int_handles, Bytes::new())
        };
        Ok(VectorIndexFile {
            core: Arc::new(VectorIndexFileCore {
                file,
                smallest: Bytes::from(smallest),
                biggest: Bytes::from(biggest),
                snap_version,
                table_id,
                index_id,
                column_id,
                is_common_handle,
                handles,
                handle_offsets,
                versions,
                index,
            }),
        })
    }

    fn get_handle_data(&self, key: u64) -> &[u8] {
        if self.is_common_handle {
            let handle_offsets: &[u32] = bytemuck::cast_slice(self.handle_offsets.chunk());
            let start = handle_offsets[key as usize] as usize;
            let end = handle_offsets[key as usize + 1] as usize;
            &self.handles[start..end]
        } else {
            let offset = key as usize * 8;
            &self.handles[offset..offset + 8]
        }
    }

    pub fn search(&self, target: &[f32], count: usize, start_ts: u64) -> Result<Vec<VectorItem>> {
        let versions: &[u64] = bytemuck::cast_slice(self.versions.chunk());
        let mut results = vec![];
        let matches = self
            .index
            .filtered_search(target, count, |key| {
                let handle = self.get_handle_data(key);
                let version = versions[key as usize];
                if version > start_ts {
                    return false;
                }
                if key > 0 {
                    let prev_key = key - 1;
                    let prev_handle = self.get_handle_data(prev_key);
                    if prev_handle == handle {
                        let prev_version = versions[prev_key as usize];
                        debug_assert!(prev_version > version);
                        if prev_version > start_ts {
                            return false;
                        }
                    }
                }
                true
            })
            .map_err(|e| Other(e.to_string()))?;
        for (i, &key) in matches.keys.iter().enumerate() {
            let handle = self.get_handle_data(key);
            let version = (&self.versions[key as usize * 8..]).get_u64_le();
            let mut value = vec![0f32; self.index.dimensions()];
            self.index
                .get(key, &mut value)
                .map_err(|e| Other(e.to_string()))?;
            let item = VectorItem {
                handle: handle.to_vec(),
                is_common_handle: self.is_common_handle,
                version,
                distance: matches.distances[i],
                value,
            };
            results.push(item);
        }
        Ok(results)
    }
}

pub struct VectorItem {
    pub handle: Vec<u8>,
    pub is_common_handle: bool,
    pub version: u64,
    pub distance: f32,
    pub value: Vec<f32>,
}

impl VectorItem {
    pub fn get_int_handle(&self) -> i64 {
        self.handle.as_slice().get_i64_le()
    }
}

pub struct VectorIndexValuesIterator {
    pub snap_version: u64,
    pub keys: Vec<Vec<u8>>,
    pub vals: Vec<Vec<u8>>,
    inner_key_off: usize,
    idx: usize,
}

impl VectorIndexValuesIterator {
    pub fn new(
        snap_version: u64,
        keys: Vec<Vec<u8>>,
        vals: Vec<Vec<u8>>,
        inner_key_off: usize,
    ) -> Self {
        VectorIndexValuesIterator {
            snap_version,
            keys,
            vals,
            inner_key_off,
            idx: 0,
        }
    }
}

impl TableIterator for VectorIndexValuesIterator {
    fn next(&mut self) {
        self.idx += 1;
    }

    fn next_version(&mut self) -> bool {
        false
    }

    fn rewind(&mut self) {
        self.idx = 0;
    }

    fn seek(&mut self, key: InnerKey<'_>) {
        self.idx = search(self.keys.len(), |i| {
            let key_data = &self.keys[i];
            let inner_key = InnerKey::from_outer_key(key_data, self.inner_key_off);
            inner_key >= key
        });
    }

    fn key(&self) -> InnerKey<'_> {
        let key_data = &self.keys[self.idx];
        InnerKey::from_outer_key(key_data, self.inner_key_off)
    }

    fn value(&self) -> Value {
        let val = &self.vals[self.idx];
        Value::decode(val)
    }

    fn valid(&self) -> bool {
        self.idx < self.keys.len()
    }
}

pub struct VectorIndexBuilder {
    index: usearch::Index,
    int_handles: Vec<i64>,
    common_handles: Vec<Vec<u8>>,
    versions: Vec<i64>,
    footer: VectorIndexFileFooter,
    is_common_handle: bool,
    metric_repr: i32,
    snap_version: u64,
    table_id: i64,
    index_id: i32,
    col_id: i32,
    num_rows: u64,
    smallest_int_handle: Option<i64>,
    biggest_int_handle: i64,
    smallest_common_handle: Vec<u8>,
    biggest_common_handle: Vec<u8>,
    pub(crate) smallest: Vec<u8>,
    pub(crate) biggest: Vec<u8>,
}

impl VectorIndexBuilder {
    pub fn new(
        dimension: usize,
        metric: &str,
        keyspace_id: u32,
        inner_key_off: usize,
        snap_version: u64,
        table_id: i64,
        index_id: i64,
        col_id: i64,
        is_common_handle: bool,
    ) -> Result<Self> {
        let mut opts = new_index_opts();
        opts.dimensions = dimension;
        opts.metric = match metric {
            "l2" => usearch::MetricKind::L2sq,
            "cosine" => usearch::MetricKind::Cos,
            _ => usearch::MetricKind::Cos,
        };
        let mut header = VectorIndexFileFooter::default();
        header.magic_number = MAGIC_NUMBER;
        let index = usearch::Index::new(&opts).map_err(|e| Other(e.to_string()))?;
        let prefix = if inner_key_off == 0 {
            ApiV2::get_txn_keyspace_prefix(keyspace_id)
        } else {
            vec![]
        };
        Ok(VectorIndexBuilder {
            index,
            int_handles: vec![],
            common_handles: vec![],
            versions: vec![],
            footer: header,
            snap_version,
            table_id,
            index_id: index_id as i32,
            col_id: col_id as i32,
            is_common_handle,
            metric_repr: opts.metric.repr,
            num_rows: 0,
            smallest_int_handle: None,
            biggest_int_handle: i64::MIN,
            smallest_common_handle: vec![],
            biggest_common_handle: vec![],
            smallest: prefix.clone(),
            biggest: prefix.clone(),
        })
    }

    pub fn add_block(&mut self, block: &Block, vec_col_off: usize) -> table::Result<()> {
        let vec_column = &block.get_columns()[vec_col_off];
        self.index
            .reserve(self.index.size() + vec_column.length())
            .unwrap();
        for i in 0..vec_column.length() {
            let vec_val = vec_column.get_value(i);
            if self.is_common_handle {
                let common_handle = block.handles.get_not_null_value(i);
                self.update_common_handle(common_handle);
                if vec_val.is_some() {
                    self.common_handles.push(common_handle.to_vec());
                }
            } else {
                let handle = block.handles.get_int_handle_value(i);
                self.update_int_handle(handle);
                if vec_val.is_some() {
                    self.int_handles.push(handle);
                }
            }
            if let Some(vec_val) = vec_val {
                let vec_f32: &[f32] = bytemuck::cast_slice(&vec_val[4..]);
                self.index
                    .add(self.num_rows, vec_f32)
                    .map_err(|e| Other(e.to_string()))?;
                let version = block.versions.get_version(i);
                self.versions.push(version as i64);
                self.num_rows += 1;
            }
        }
        Ok(())
    }

    fn update_int_handle(&mut self, handle: i64) {
        if self.smallest_int_handle.is_none() {
            self.smallest_int_handle = Some(handle);
        }
        self.biggest_int_handle = handle;
    }

    fn update_common_handle(&mut self, common_handle: &[u8]) {
        if self.smallest_common_handle.is_empty() {
            self.smallest_common_handle = common_handle.to_vec();
        }
        self.biggest_common_handle.truncate(0);
        self.biggest_common_handle.extend_from_slice(common_handle);
    }

    pub fn build(&mut self) -> Result<Vec<u8>> {
        let entry_count = self.num_rows as usize;
        let handles_size = entry_count * 8;
        let versions_size = entry_count * 8;
        let index_size = self.index.serialized_length();
        self.footer.index_size = index_size as u32;
        if self.is_common_handle {
            self.smallest
                .extend_from_slice(&encode_common_handle_for_test(
                    self.table_id,
                    self.smallest_common_handle.as_slice(),
                ));
            self.biggest
                .extend_from_slice(&encode_common_handle_for_test(
                    self.table_id,
                    self.biggest_common_handle.as_slice(),
                ));
        } else {
            self.smallest.extend_from_slice(&encode_row_key(
                self.table_id,
                self.smallest_int_handle.unwrap(),
            ));
            self.biggest
                .extend_from_slice(&encode_row_key(self.table_id, self.biggest_int_handle));
        }
        let mut props_buf = vec![];
        let mut write_prop = |key: &str, val: &[u8]| {
            props_buf.put_u16_le(key.len() as u16);
            props_buf.extend_from_slice(key.as_bytes());
            props_buf.put_u32_le(val.len() as u32);
            props_buf.extend_from_slice(val);
        };
        write_prop(PROP_SNAP_VERSION, &self.snap_version.to_le_bytes());
        write_prop(PROP_TABLE_ID, &self.table_id.to_le_bytes());
        write_prop(PROP_INDEX_ID, &self.index_id.to_le_bytes());
        write_prop(PROP_COLUMN_ID, &self.col_id.to_le_bytes());
        write_prop(PROP_IS_COMMON_HANDLE, &[self.is_common_handle as u8]);
        write_prop(PROP_METRIC_REPR, &self.metric_repr.to_le_bytes());
        write_prop(PROP_SMALLEST, &self.smallest);
        write_prop(PROP_BIGGEST, &self.biggest);
        self.footer.props_size = props_buf.len() as u32;
        let footer_data = self.footer.marshal();
        let mut buf = Vec::with_capacity(
            index_size + versions_size + handles_size + props_buf.len() + footer_data.len(),
        );
        buf.resize(index_size, 0);
        self.index
            .save_to_buffer(&mut buf)
            .map_err(|e| Other(e.to_string()))?;
        buf.extend_from_slice(bytemuck::cast_slice(&self.versions));
        if self.is_common_handle {
            let mut handle_offsets = Vec::with_capacity(entry_count + 1);
            handle_offsets.push(0);
            let total_handle_size = self.common_handles.iter().map(|h| h.len()).sum::<usize>();
            let mut handle_data = Vec::with_capacity(total_handle_size);
            for i in 0..entry_count {
                handle_data.extend_from_slice(&self.common_handles[i]);
                handle_offsets.push(handle_data.len() as u32);
            }
            buf.extend_from_slice(bytemuck::cast_slice(&handle_offsets));
            buf.extend_from_slice(&handle_data);
        } else {
            buf.extend_from_slice(bytemuck::cast_slice(&self.int_handles));
        }
        buf.extend_from_slice(&props_buf);
        buf.extend_from_slice(&footer_data);
        Ok(buf)
    }
}

const PROP_SMALLEST: &str = "smallest";
const PROP_BIGGEST: &str = "biggest";
const PROP_SNAP_VERSION: &str = "snap_ver";
const PROP_TABLE_ID: &str = "tbl_id";
const PROP_INDEX_ID: &str = "idx_id";
const PROP_COLUMN_ID: &str = "col_id";
const PROP_IS_COMMON_HANDLE: &str = "c_h";
const PROP_METRIC_REPR: &str = "m_r";

fn new_index_opts() -> IndexOptions {
    let mut opts = IndexOptions::default();
    opts.connectivity = CONNECTIVITY;
    opts.expansion_add = EXPANSION_ADD;
    opts.expansion_search = EXPANSION_SEARCH;
    opts.quantization = QUANTIZATION;
    opts
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use bstr::ByteSlice;
    use tidb_query_datatype::{
        codec::{
            data_type::VectorFloat32,
            mysql::VectorFloat32Encoder,
            table::{encode_common_handle_for_test, encode_row_key},
        },
        FieldTypeAccessor, FieldTypeTp,
    };
    use tipb::ColumnInfo;

    use crate::table::{
        columnar::{
            new_common_handle_column_info, new_int_handle_column_info, new_version_column_info,
            Block, Schema, SchemaBuf,
        },
        vector_index::{VectorIndexBuilder, VectorIndexFile},
    };

    #[test]
    fn test_vector_index_build() {
        let i_to_common_handle = |i: i64| -> Vec<u8> { format!("{:08x}", i).as_bytes().to_vec() };
        for common_handle in [true, false] {
            let dimension = 3;
            let mut builder =
                VectorIndexBuilder::new(dimension, "cosine", 1, 4, 1, 1, 1, 1, common_handle)
                    .unwrap();
            let mut schema_buf = SchemaBuf::default();
            if common_handle {
                schema_buf.handle_column = new_common_handle_column_info();
            } else {
                schema_buf.handle_column = new_int_handle_column_info();
            }
            schema_buf.version_column = new_version_column_info();
            let mut vec_col_info = ColumnInfo::new();
            vec_col_info.set_column_id(1);
            vec_col_info.set_tp(FieldTypeTp::TiDbVectorFloat32 as i32);
            vec_col_info.set_flen(dimension as isize);
            schema_buf.columns.push(vec_col_info);
            let schema = Schema::new(schema_buf);
            let mut block = Block::new(&schema);
            for i in 100..200i64 {
                if common_handle {
                    block.handles.push_value(&i_to_common_handle(i));
                } else {
                    block.handles.push_value(&i.to_le_bytes());
                }
                block.versions.push_value(&1u64.to_le_bytes());
            }
            let vec_col_buf = &mut block.columns[0];
            for i in 100..200i64 {
                let mut vec_f32_val = vec![];
                for _ in 0..dimension {
                    vec_f32_val.push(i as f32);
                }
                let vec_f32 = VectorFloat32::copy_from_f32(&[i as f32, i as f32, i as f32]);
                let mut buf = vec![];
                buf.write_vector_float32(vec_f32.as_ref()).unwrap();
                vec_col_buf.push_value(&buf);
            }
            builder.add_block(&block, 0).unwrap();
            let data = builder.build().unwrap();
            let mem_file = Arc::new(crate::table::file::InMemFile::new(1, data.into()));
            let vec_idx = VectorIndexFile::new(mem_file).unwrap();
            assert_eq!(vec_idx.index.size(), 100);
            assert_eq!(vec_idx.table_id, 1);
            assert_eq!(vec_idx.index_id, 1);
            assert_eq!(vec_idx.column_id, 1);
            assert_eq!(vec_idx.snap_version, 1);
            assert_eq!(vec_idx.is_common_handle, common_handle);
            if common_handle {
                assert_eq!(
                    vec_idx.smallest.as_bytes(),
                    encode_common_handle_for_test(1, &i_to_common_handle(100)).as_slice()
                );
                assert_eq!(
                    vec_idx.biggest.as_bytes(),
                    encode_common_handle_for_test(1, &i_to_common_handle(199)).as_slice()
                );
            } else {
                assert_eq!(
                    vec_idx.smallest.as_bytes(),
                    encode_row_key(1, 100).as_slice()
                );
                assert_eq!(
                    vec_idx.biggest.as_bytes(),
                    encode_row_key(1, 199).as_slice()
                );
            }
            for key in 0u64..100 {
                let mut vec_val = vec![0f32; dimension];
                let cnt = vec_idx.index.get(key, &mut vec_val).unwrap();
                assert_eq!(cnt, 1);
                if common_handle {
                    assert_eq!(
                        vec_idx.get_handle_data(key),
                        i_to_common_handle(100 + key as i64)
                    );
                } else {
                    assert_eq!(
                        vec_idx.get_handle_data(key),
                        &(100 + key as i64).to_le_bytes()
                    );
                }
            }
        }
    }
}
