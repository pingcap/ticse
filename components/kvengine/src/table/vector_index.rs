// Copyright 2024 TiKV Project Authors. Licensed under Apache-2.0.

use std::{collections::HashSet, ops::Deref, sync::Arc};

use api_version::ApiV2;
use bytes::{Buf, BufMut, Bytes};
use tidb_query_datatype::codec::table::encode_row_key;
use usearch::IndexOptions;

use crate::{
    table,
    table::{columnar::Block, file::File, Error::Other, Result},
};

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
            {
                index.files.push(vec_idx_file);
                return;
            }
        }
        let mut index = VectorIndex::new(vec_idx_file.table_id(), vec_idx_file.index_id());
        index.files.push(vec_idx_file);
        self.indexes.push(index);
    }

    pub fn remove_index_file(&mut self, table_id: i64, index_id: i64, remove_file_ids: &[u64]) {
        for index in &mut self.indexes {
            if index.table_id == table_id && index.index_id == index_id {
                index
                    .files
                    .retain(|f| !remove_file_ids.contains(&f.file_id));
                break;
            }
        }
        self.indexes.retain(|index| !index.files.is_empty());
    }

    pub fn get(&self, table_id: i64, index_id: i64) -> Option<VectorIndex> {
        for index in &self.indexes {
            if index.table_id == table_id && index.index_id == index_id {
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
    pub(crate) files: Vec<VectorIndexFile>,
}

impl VectorIndex {
    pub(crate) fn new(table_id: i64, index_id: i64) -> VectorIndex {
        VectorIndex {
            table_id,
            index_id,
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
                handles_dedup.insert(item.handle);
                results.push(item);
            }
        }
        results.sort_by(|a, b| a.distance.partial_cmp(&b.distance).unwrap());
        Ok(results)
    }
}

#[derive(Default)]
#[repr(C)]
pub struct VectorIndexFileHeader {
    format_ver: u32,
    num_rows: u32,
    snap_version: u64,
    table_id: i64,
    index_id: i64,
    metric_repr: i32,
    props_len: u32,
}

impl VectorIndexFileHeader {
    fn unmarshal(&mut self, mut data: &[u8]) {
        self.format_ver = data.get_u32_le();
        self.num_rows = data.get_u32_le();
        self.snap_version = data.get_u64_le();
        self.table_id = data.get_i64_le();
        self.index_id = data.get_i64_le();
        self.metric_repr = data.get_i32_le();
        self.props_len = data.get_u32_le();
    }

    fn marshal(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(std::mem::size_of::<VectorIndexFileHeader>());
        buf.put_u32_le(self.format_ver);
        buf.put_u32_le(self.num_rows);
        buf.put_u64_le(self.snap_version);
        buf.put_i64_le(self.table_id);
        buf.put_i64_le(self.index_id);
        buf.put_i32_le(self.metric_repr);
        buf.put_u32_le(self.props_len);
        buf
    }
}

#[derive(Clone)]
pub struct VectorIndexFile {
    core: Arc<VectorIndexFileCore>,
}

impl VectorIndexFile {
    pub fn file_id(&self) -> u64 {
        self.core.file_id
    }

    pub fn file_size(&self) -> u64 {
        self.core.data.len() as u64
    }

    pub fn snap_version(&self) -> u64 {
        self.core.header.snap_version
    }

    pub fn table_id(&self) -> i64 {
        self.core.header.table_id
    }

    pub fn index_id(&self) -> i64 {
        self.core.header.index_id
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
    file_id: u64,
    header: VectorIndexFileHeader,
    smallest: Bytes,
    biggest: Bytes,
    int_handles: Bytes,
    versions: Bytes,
    data: Bytes,
    index: usearch::Index,
}

unsafe impl Send for VectorIndexFileCore {}
unsafe impl Sync for VectorIndexFileCore {}

impl VectorIndexFile {
    pub fn new(file: Arc<dyn File>) -> Result<Self> {
        let mut header = VectorIndexFileHeader::default();
        let header_size = std::mem::size_of::<VectorIndexFileHeader>();
        let header_data = file.read(0, header_size)?;
        header.unmarshal(&header_data);
        let data = file.read(0, file.size() as usize)?;
        let mut offset = header_size;
        let prop_len = header.props_len as usize;
        let prop_data = data.slice(offset..offset + prop_len);
        let mut prop_data_buf = prop_data.chunk();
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
            let prop_value = &prop_data_buf[..prop_val_len as usize];
            prop_data_buf.advance(prop_val_len as usize);
            if prop_key == PROP_SMALLEST.as_bytes() {
                smallest = prop_value.to_vec();
            } else if prop_key == PROP_BIGGEST.as_bytes() {
                biggest = prop_value.to_vec();
            }
        }
        let length = header.num_rows as usize * 8;
        let int_handles = data.slice(offset..offset + length);
        offset += length;
        let versions = data.slice(offset..offset + length);
        offset += length;
        let mut opts = new_index_opts();
        opts.metric.repr = header.metric_repr;
        let index = usearch::Index::new(&opts).unwrap();
        index.load_from_buffer(&data[offset..]).unwrap();
        Ok(VectorIndexFile {
            core: Arc::new(VectorIndexFileCore {
                file_id: file.id(),
                header,
                smallest: Bytes::from(smallest),
                biggest: Bytes::from(biggest),
                int_handles,
                versions,
                data,
                index,
            }),
        })
    }

    pub fn search(&self, target: &[f32], count: usize, start_ts: u64) -> Result<Vec<VectorItem>> {
        let int_handles: &[i64] = bytemuck::cast_slice(self.int_handles.chunk());
        let versions: &[u64] = bytemuck::cast_slice(self.versions.chunk());
        let mut results = vec![];
        let matches = self
            .index
            .filtered_search(target, count, |key| {
                let handle = int_handles[key as usize];
                let version = versions[key as usize];
                if version > start_ts {
                    return false;
                }
                if key > 0 {
                    let prev_off = (key - 1) as usize;
                    let prev_handle = int_handles[prev_off];
                    if prev_handle == handle {
                        let prev_version = versions[prev_off];
                        debug_assert!(prev_version > version);
                        if prev_version > start_ts {
                            return false;
                        }
                    }
                }
                true
            })
            .map_err(|e| Other(e.to_string()))?;
        for i in 0..matches.keys.len() {
            let handle = (&self.int_handles[i * 8..]).get_i64_le();
            let version = (&self.versions[i * 8..]).get_u64_le();
            let mut value = vec![0f32; self.index.dimensions()];
            self.index
                .get(matches.keys[i], &mut value)
                .map_err(|e| Other(e.to_string()))?;
            let item = VectorItem {
                handle,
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
    pub handle: i64,
    pub version: u64,
    pub distance: f32,
    pub value: Vec<f32>,
}

pub struct VectorIndexBuilder {
    index: usearch::Index,
    int_handles: Vec<i64>,
    versions: Vec<i64>,
    header: VectorIndexFileHeader,
    smallest_int_handle: Option<i64>,
    biggest_int_handle: i64,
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
    ) -> Result<Self> {
        let mut opts = new_index_opts();
        opts.dimensions = dimension;
        opts.metric = match metric {
            "l2" => usearch::MetricKind::L2sq,
            "cosine" => usearch::MetricKind::Cos,
            _ => usearch::MetricKind::Cos,
        };
        let mut header = VectorIndexFileHeader::default();
        header.metric_repr = opts.metric.repr;
        header.snap_version = snap_version;
        header.table_id = table_id;
        header.index_id = index_id;
        let index = usearch::Index::new(&opts).map_err(|e| Other(e.to_string()))?;
        let prefix = if inner_key_off == 0 {
            ApiV2::get_txn_keyspace_prefix(keyspace_id)
        } else {
            vec![]
        };
        Ok(VectorIndexBuilder {
            index,
            int_handles: vec![],
            versions: vec![],
            header,
            smallest_int_handle: None,
            biggest_int_handle: i64::MIN,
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
            let handle = block.handles.get_int_handle_value(i);
            self.update_int_handle(handle);
            let version = block.versions.get_version(i);
            if let Some(vec_val) = vec_column.get_value(i) {
                let vec_f32: &[f32] = bytemuck::cast_slice(&vec_val[4..]);
                self.index
                    .add(self.header.num_rows as u64, vec_f32)
                    .map_err(|e| Other(e.to_string()))?;
                self.int_handles.push(handle);
                self.versions.push(version as i64);
                self.header.num_rows += 1;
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

    pub fn build(&mut self) -> Result<Vec<u8>> {
        let entry_count = self.header.num_rows as usize;
        let handles_size = entry_count * 8;
        let versions_size = entry_count * 8;
        let index_size = self.index.serialized_length();
        let header_data = self.header.marshal();
        self.smallest.extend_from_slice(&encode_row_key(
            self.header.table_id,
            self.smallest_int_handle.unwrap(),
        ));
        self.biggest.extend_from_slice(&encode_row_key(
            self.header.table_id,
            self.biggest_int_handle,
        ));
        let mut props_buf = vec![];
        props_buf.put_u16_le(PROP_SMALLEST.len() as u16);
        props_buf.extend_from_slice(PROP_SMALLEST.as_bytes());
        props_buf.put_u32_le(self.smallest.len() as u32);
        props_buf.extend_from_slice(&self.smallest);
        props_buf.put_u16_le(PROP_BIGGEST.len() as u16);
        props_buf.extend_from_slice(PROP_BIGGEST.as_bytes());
        props_buf.put_u32_le(self.biggest.len() as u32);
        props_buf.extend_from_slice(&self.biggest);
        let aligned_props_len = (props_buf.len() + 7) & !7;
        props_buf.resize(aligned_props_len, 0);
        let mut buf = Vec::with_capacity(
            header_data.len() + props_buf.len() + handles_size + versions_size + index_size,
        );
        buf.extend_from_slice(&header_data);
        buf.extend_from_slice(&props_buf);
        buf.extend_from_slice(bytemuck::cast_slice(&self.int_handles));
        buf.extend_from_slice(bytemuck::cast_slice(&self.versions));
        let offset = buf.len();
        buf.resize(offset + index_size, 0);
        let idx_buf = &mut buf[offset..];
        self.index
            .save_to_buffer(idx_buf)
            .map_err(|e| Other(e.to_string()))?;
        Ok(buf)
    }
}

const PROP_SMALLEST: &str = "smallest";
const PROP_BIGGEST: &str = "biggest";

fn new_index_opts() -> IndexOptions {
    let mut opts = IndexOptions::default();
    opts.connectivity = CONNECTIVITY;
    opts.expansion_add = EXPANSION_ADD;
    opts.expansion_search = EXPANSION_SEARCH;
    opts.quantization = QUANTIZATION;
    opts
}
